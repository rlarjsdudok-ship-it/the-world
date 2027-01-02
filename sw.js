/* PWA_V1 더월드 오프라인 캐시: 껍데기는 미리, 팩·그림은 받은 만큼 캐시 */
var VERSION='2027-01-02-12';
var SHELL='the-world-shell-'+VERSION;
var RUNTIME='the-world-runtime-'+VERSION;
var PRECACHE=['./','./index.html','./manifest.webmanifest','./icon-192.png','./icon-512.png','./apple-touch-icon.png'];
self.addEventListener('install',function(e){
  e.waitUntil(caches.open(SHELL).then(function(c){
    return Promise.all(PRECACHE.map(function(u){return c.add(u).catch(function(){});}));
  }));
});
self.addEventListener('activate',function(e){
  e.waitUntil(caches.keys().then(function(keys){
    return Promise.all(keys.filter(function(k){return k!==SHELL&&k!==RUNTIME;}).map(function(k){return caches.delete(k);}));
  }).then(function(){return self.clients.claim();}));
});
self.addEventListener('message',function(e){
  if(e.data&&e.data.type==='SKIP_WAITING')self.skipWaiting();
});
function putCache(req,res){
  if(!res||res.status!==200)return res;
  var copy=res.clone();
  caches.open(RUNTIME).then(function(c){return c.put(req,copy);}).catch(function(){});
  return res;
}
self.addEventListener('fetch',function(e){
  var req=e.request;
  if(req.method!=='GET')return;
  var url;
  try{url=new URL(req.url);}catch(err){return;}
  if(url.origin!==self.location.origin)return;
  var path=url.pathname;
  // 멀티·계정 API는 캐시하지 않는다
  if(/\/(state|events|account|party|trade|farm|chat|login|register)(\/|$)/.test(path))return;
  if(req.mode==='navigate'){
    e.respondWith(fetch(req).then(function(res){return putCache('./index.html',res.clone())&&res;}).catch(function(){
      return caches.match('./index.html').then(function(r){return r||caches.match('./');});
    }));
    return;
  }
  if(/\/sw\.js$/.test(path)||/manifest\.webmanifest$/.test(path)){
    e.respondWith(fetch(req).catch(function(){return caches.match(req);}));
    return;
  }
  if(/\/pack\d+\.js$/.test(path)){
    // 주소에 버전 꼬리표가 있어 캐시 우선. 용량이 커서 저장 실패는 조용히 넘긴다.
    e.respondWith(caches.match(req).then(function(hit){
      return hit||fetch(req).then(function(res){return putCache(req,res);});
    }));
    return;
  }
  if(/\.(png|jpg|webp|mp3|json|ico)$/.test(path)||path.indexOf('/assets/')>=0){
    e.respondWith(caches.match(req).then(function(hit){
      var net=fetch(req).then(function(res){return putCache(req,res);}).catch(function(){return hit;});
      return hit||net;
    }));
  }
});
/* NOTIFY_V1: 폰 알림을 누르면 게임 화면으로 돌아온다 */
self.addEventListener('notificationclick',function(e){
  e.notification.close();
  e.waitUntil(clients.matchAll({type:'window',includeUncontrolled:true}).then(function(list){
    for(var i=0;i<list.length;i++){
      var c=list[i];
      if(c.url.indexOf(self.location.origin)===0&&'focus' in c)return c.focus();
    }
    if(clients.openWindow)return clients.openWindow('./');
  }));
});
