'use strict';
const fs = require('node:fs');
const http = require('node:http');
const { once } = require('node:events');
const path = require('node:path');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const os = require('node:os');
const pkg = 'lab0';
const src = fs.readFileSync(path.join(__dirname, '../../files/npm-read-retry.js'), 'utf8');
const front = require('node:vm').runInNewContext(src+'\nmetadataFront', {Buffer, setTimeout, clearTimeout, console});
async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}
async function test() {
  let count = 0, scenario, url;
  const backend = http.createServer((req,res)=>{
    count++;
    const body=JSON.stringify({name:pkg,'dist-tags':{latest:'1.0.0'},versions:{'1.0.0':{
      name:pkg,version:'1.0.0',dist:{tarball:url+'/lab0.tgz',shasum:'0'.repeat(40)}}}});
    if (scenario==='large') {
      res.writeHead(200,{'Content-Type':'application/json'});
      res.write(' '.repeat(2100000)); res.end('{}'); return;
    }
    if (scenario==='broken' || (scenario==='cut' && count===1)) {
      res.writeHead(200,{'Content-Type':'application/json','Content-Length':body.length});
      res.write(body.slice(0,8)); setTimeout(()=>res.destroy(),20); return;
    }
    if (scenario==='malformed') { res.writeHead(200,{'Content-Type':'application/json'}).end('{'); return; }
    if (typeof scenario==='number') {res.writeHead(scenario).end();return;}
    res.writeHead(200,{'Content-Type':'application/json'}).end(body);
  });
  const upstreamPort=await listen(backend);
  const gateway=front(http,upstreamPort);
  url='http://127.0.0.1:'+await listen(gateway);
  const get = async (mode,status,n,opts={},suffix='/lab0') => {
    scenario=mode;count=0;
    const res=await fetch(url+suffix,opts);
    const body=await res.text();
    assert.equal(res.status,status);
    assert.equal(count,n);
    if(mode==='cut') assert.equal(JSON.parse(body).name,pkg);
    if(mode==='large') assert.equal(body.length,2100002);
  };
  try {
    await get('cut',200,2);
    await get('cut',200,2,{},'/@scope%2flab0');
    await get('broken',502,2);
    await get('malformed',502,2);
    await get('large',200,1);
    for(const status of [502,503,504])await get(status,status,2);
    for(const status of [401,403,404,429])await get(status,status,1);
    await get(502,502,1,{headers:{authorization:'test'}});
    await get(502,502,1,{headers:{range:'bytes=1-2'}});
    await get(502,502,1,{method:'POST',body:'test'});
    await get(502,502,1,{},'/lab0/-/lab0.tgz');
    await get(200,200,1);
    console.log('PASS HTTP guard cases=17');
    if (process.argv[2]) {
      for (const guarded of [false,true]) {
        const temp=fs.mkdtempSync(path.join(os.tmpdir(),'npm-rc-test-'));
        try {
          fs.writeFileSync(path.join(temp,'package.json'),JSON.stringify({name:'client',version:'1.0.0',dependencies:{lab0:'1.0.0'}}));
          count=0;scenario='cut';
          const child=spawn(process.execPath,[path.resolve(process.argv[2]),'install','--package-lock-only','--ignore-scripts','--no-audit','--no-fund','--no-update-notifier','--fetch-retries=3','--fetch-retry-mintimeout=100','--registry='+(guarded?url:'http://127.0.0.1:'+upstreamPort)],{cwd:temp,env:{HOME:temp,PATH:process.env.PATH},stdio:'ignore'});
          const [rc]=await once(child,'exit');
          console.log('npm guard='+guarded,'exit='+rc,'origin='+count);
          assert.equal(rc,guarded?0:1);
          assert.equal(count,guarded?2:1);
          if(guarded)assert.equal(JSON.parse(fs.readFileSync(path.join(temp,'package-lock.json'))).packages['node_modules/lab0'].version,'1.0.0');
        }finally{fs.rmSync(temp,{recursive:true,force:true});}
      }
    }
  }finally{gateway.close();backend.close();}
}
test().catch(err=>{console.error(err);process.exitCode=1;});
