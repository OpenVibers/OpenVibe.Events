'use strict';
// All rows, clocks, and processes here use the isolated SDK test database.
const assert = require('node:assert/strict');
const { performance } = require('node:perf_hooks');
const { spawn } = require('node:child_process');
const { testDb, pgAvailable } = require('./db');
const { createDb } = require('openvibe-sdk/db');
const { createStore } = require('../server/store');
const { load } = require('../server/config');
const { receiptDays } = require('../server/receipt-retention');
const { boot, envelope, request, serviceToken, manualClock } = require('./helpers');

const DAY = 86400000, NOW = 1000 * DAY, N = 200000;
const PUBLISH = 'events:publish', CONSUMER = 'fixture:consumer';
const options = { now: NOW, retentionDays: 30, replayRetentionDays: 365, receiptRetentionDays: 90 };
const count = (db) => db.value('SELECT count(*) FROM idempotency_receipts');
const has = async (db, consumer, event) => Boolean(await db.maybe('SELECT 1 FROM idempotency_receipts WHERE consumer=$1 AND event_id=$2', [consumer, event]));
const insert = (db, consumer, event, at) => db.exec('INSERT INTO idempotency_receipts VALUES ($1,$2,$3)', [consumer, event, at]);
const seed = (db, consumer, at, n) => db.exec("INSERT INTO idempotency_receipts SELECT $1, 'old-'||i, $2 FROM generate_series(1,$3::int) i", [consumer,at,n]);

async function boundary() {
    const d = await testDb();
    try {
        const c = load({});
        assert.equal(c.receiptRetentionDays, 90);
        assert.equal(c.consumerReceiptRetentionDays, 400);
        assert.equal(receiptDays({retentionDays:1,receiptRetentionDays:1}).publish,14);
        assert.equal(receiptDays({retentionDays:120,receiptRetentionDays:90}).publish,120);
        assert.equal(load({ EVENTS_RECEIPT_RETENTION_DAYS:'120' }).receiptRetentionDays, 120);
        assert.equal(load({ EVENTS_REPLAY_RETENTION_DAYS:'600' }).consumerReceiptRetentionDays, 635);
        assert.equal(load({ EVENTS_CONSUMER_RECEIPT_RETENTION_DAYS:'800' }).consumerReceiptRetentionDays, 800);
        assert.equal(load({ EVENTS_CONSUMER_RECEIPT_RETENTION_DAYS:'5' }).consumerReceiptRetentionDays, 400);
        const db = d.db;
        for (const [kind,days] of [[PUBLISH,90],[CONSUMER,400]]) {
            await insert(db,kind,'older',NOW-days*DAY-1);
            await insert(db,kind,'equal',NOW-days*DAY);
            await insert(db,kind,'younger',NOW-days*DAY+1);
        }
        const r = await createStore(db).prune(options);
        assert.equal(r.receipts,2);
        for (const kind of [PUBLISH,CONSUMER]) {
            assert.equal(await has(db,kind,'older'),false);
            assert.equal(await has(db,kind,'equal'),true);
            assert.equal(await has(db,kind,'younger'),true);
        }
        assert.equal(await count(db),4);
        const idx = await db.many("SELECT indexname FROM pg_indexes WHERE schemaname=current_schema() AND indexname IN ('idx_receipts_publish_age','idx_receipts_consumer_age')");
        assert.equal(idx.length,2);
        // A missing/incomplete age index must not trigger a table scan and erase rows.
        const owner=db.store==='postgresql'?createDb({url:d.directUrl,service:'events-receipt-test-index'}):db;
        try { await owner.query('DROP INDEX idx_receipts_publish_age'); } finally { if(owner!==db) await owner.close(); }
        await insert(db,PUBLISH,'old-but-index-missing',NOW-91*DAY);
        await assert.rejects(createStore(db).prune(options),/requires both valid age indexes/);
        assert.equal(await has(db,PUBLISH,'old-but-index-missing'),true);
        console.log('receipt boundaries: exact millisecond retained, older removed; both indexes present, missing index defers cleanup');
    } finally { await d.close(); }
}

async function duplicate() {
    const d = await testDb();
    const clock = manualClock(NOW-91*DAY), h = await boot({ db:d.db, clock, fetchImpl:async()=>{throw new Error('no external requests');} });
    try {
        const token = serviceToken('live',['events.event.publish']);
        const send = (body) => request(h.base,'POST','/api/v1/events',{token,body});
        const old = envelope(), young = envelope(), hot = envelope();
        const a = await send(old); assert.equal(a.status,201);
        clock.t=NOW-89*DAY;
        const b = await send(young); assert.equal(b.status,201);
        clock.t=NOW;
        const c = await send(hot); assert.equal(c.status,201);
        // Test the hot-ID guard independently of the archive-ID guard.
        await d.db.exec('UPDATE idempotency_receipts SET processed_at=$1 WHERE consumer=$2 AND event_id=$3',[NOW-91*DAY,PUBLISH,hot.event_id]);
        const latest = await h.store.lastSeq();
        const r = await h.store.prune(options);
        assert.equal(r.archived,2);
        assert.equal(r.receipts,2);
        assert.equal(await has(d.db,PUBLISH,old.event_id),false);
        assert.equal(await has(d.db,PUBLISH,young.event_id),true);
        assert.equal(await has(d.db,PUBLISH,hot.event_id),false);
        for (const [env,first] of [[old,a],[young,b],[hot,c]]) {
            const again=await send(env);
            assert.equal(again.status,200,again.text);
            assert.equal(again.body.duplicate,true);
            assert.equal(again.body.cursor,first.body.cursor);
        }
        assert.equal(await h.store.lastSeq(),latest);
        assert.equal(await d.db.value('SELECT count(*) FROM events'),1);
        assert.equal(await d.db.value('SELECT count(*) FROM events_archive'),2);
        console.log('publish: old archive and hot IDs remain duplicates without receipts; younger receipt remains');
    } finally { await h.stop(); await d.close(); }
}

async function large() {
    const d = await testDb();
    try {
        const db=d.db;
        await seed(db,PUBLISH,NOW-91*DAY,N/2);
        await seed(db,CONSUMER,NOW-401*DAY,N/2);
        await insert(db,PUBLISH,'keep',NOW-90*DAY);
        await insert(db,CONSUMER,'keep',NOW-400*DAY);
        if(db.store==='postgresql'){
            const owner=createDb({url:d.directUrl,service:'events-receipt-test-analyze'});
            try { await owner.query('ANALYZE idempotency_receipts'); } finally { await owner.close(); }
        }
        const counts=[], gaps=[], timings=[], plans=[];
        let lastEnd;
        const wrapped=new Proxy(db,{get(target,k){
            if(k==='exec') return async(sql,values)=>{
                if(!/^DELETE FROM idempotency_receipts/.test(sql)) return target.exec(sql,values);
                assert.equal(target.inTransaction(),false,'each deletion commits on its own');
                assert.equal(values[1],2000);
                if(target.store==='postgresql' && plans.length<2 && !plans.some(p=>p.kind===sql.includes("consumer = 'events:publish'"))) {
                    const rollback = new Error('benchmark rollback');
                    let plan;
                    try { await target.tx(async t=>{
                        const rows=await t.many('EXPLAIN (ANALYZE, BUFFERS) '+sql,values);
                        plan=rows.map(r=>r['QUERY PLAN']).join('\n');
                        throw rollback;
                    }); } catch(err) { if(err!==rollback) throw err; }
                    const kind=sql.includes("consumer = 'events:publish'");
                    plans.push({kind,plan});
                    const index=kind?'idx_receipts_publish_age':'idx_receipts_consumer_age';
                    assert.ok(plan.includes(index),plan);
                    console.log(plan);
                }
                const started=performance.now();
                if(lastEnd!==undefined) gaps.push(started-lastEnd);
                const n=await target.exec(sql,values);
                timings.push(performance.now()-started);
                lastEnd=performance.now(); counts.push(n); return n;
            };
            const v=target[k]; return typeof v==='function'?v.bind(target):v;
        }});
        assert.equal((await createStore(wrapped).prune(options)).receipts,N);
        assert.equal(counts.length,100);
        if(db.store==='postgresql') assert.equal(plans.length,2,'measure both actual indexed delete plans');
        assert.ok(counts.every(n=>n===2000));
        assert.ok(gaps.every(n=>n>=90),'pause between every full batch');
        assert.equal(await count(db),2);
        assert.equal(await has(db,PUBLISH,'keep'),true);
        assert.equal(await has(db,CONSUMER,'keep'),true);
        const sorted=timings.slice().sort((a,b)=>a-b);
        console.log(`${db.store}: ${N} expired receipts in ${counts.length} x 2000; SQL median ${sorted[50].toFixed(2)}ms p95 ${sorted[95].toFixed(2)}ms max ${sorted.at(-1).toFixed(2)}ms, min pause ${Math.min(...gaps).toFixed(2)}ms`);
    } finally { await d.close(); }
}

async function stopBetweenBatches() {
    const d=await testDb();
    try {
        await seed(d.db,PUBLISH,NOW-91*DAY,2005);
        const controller=new AbortController();
        const wrapped=new Proxy(d.db,{get(target,k){
            if(k==='exec')return async(sql,values)=>{
                const n=await target.exec(sql,values);
                if(/^DELETE FROM idempotency_receipts/.test(sql)) controller.abort();
                return n;
            };
            const v=target[k]; return typeof v==='function'?v.bind(target):v;
        }});
        const result=await createStore(wrapped).prune({...options,signal:controller.signal});
        assert.equal(result.receipts,2000);
        assert.equal(await count(d.db),5);
        console.log('receipt stop: current commit completes, no next batch');
    } finally {await d.close();}
}

function worker(url) {
    return new Promise((resolve,reject)=>{
        const p=spawn(process.execPath,[__filename,'--receipt-worker'],{env:{...process.env,RECEIPT_FIXTURE_URL:url},stdio:['ignore','pipe','pipe']});
        let out='',err='';
        p.stdout.on('data',b=>{out+=b});p.stderr.on('data',b=>{err+=b});
        p.on('error',reject);p.on('close',code=>code===0?resolve(Number(out.trim())):reject(new Error(err)));
    });
}
async function concurrent() {
    const d=await testDb({store:'pg'});
    try {
        await seed(d.db,PUBLISH,NOW-91*DAY,N/2);
        await seed(d.db,CONSUMER,NOW-401*DAY,N/2);
        await insert(d.db,PUBLISH,'keep',NOW-90*DAY);
        await insert(d.db,CONSUMER,'keep',NOW-400*DAY);
        const totals=await Promise.all([worker(d.url),worker(d.url)]);
        assert.equal(totals[0]+totals[1],N);
        assert.ok(totals.every(n=>n>0),'independent processes both made progress');
        assert.equal(await count(d.db),2);
        assert.equal(await has(d.db,PUBLISH,'keep'),true);
        assert.equal(await has(d.db,CONSUMER,'keep'),true);
        console.log('native PostgreSQL concurrent processes: '+totals.join(' + '));
    } finally {await d.close();}
}
(async()=>{
    if(process.argv.includes('--receipt-worker')){
        // Only the SDK fixture URL generated by the test above is accepted by this child.
        const db=createDb({url:process.env.RECEIPT_FIXTURE_URL,service:'events-receipt-test'});
        try { console.log((await createStore(db).prune(options)).receipts); } finally {await db.close();}
    } else {
        await boundary(); await duplicate(); await large(); await stopBetweenBatches();
        if(pgAvailable() && process.env.EVENTS_TEST_STORE==='pg') await concurrent();
    }
})().catch(err=>{console.error(err);process.exitCode=1;});
