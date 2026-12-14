// Minimal Supabase Realtime broadcast client (Phoenix protocol over WebSocket, ES5).
var RT_KEY='eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Iml5b3NldXJ3eWNyeXlrcm5sYmlnIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NzI3NDc5NjAsImV4cCI6MjA4ODMyMzk2MH0.tDCY0ptiSALDaR5BKKrhJ7JYz_mlo6zPyVkpbaNRTN4';
var RT_URL=(function(){var m=/[?&]rt=([^&#]+)/.exec(location.search);return m?decodeURIComponent(m[1]):'wss://iyoseurwycryykrnlbig.supabase.co/realtime/v1/websocket?apikey='+RT_KEY+'&vsn=1.0.0'})();
function RT(code,onMsg,onStatus){
  var ws=null,ref=0,joinRef=null,joined=false,queue=[],hb=null,topic='realtime:rttm-'+code,closed=false;
  function raw(o){try{ws.send(JSON.stringify(o))}catch(e){}}
  function open(){
    try{ws=new WebSocket(RT_URL)}catch(e){setTimeout(open,3000);return}
    ws.onopen=function(){joinRef=String(++ref);raw({topic:topic,event:'phx_join',payload:{config:{broadcast:{self:false,ack:false},presence:{key:''},private:false},access_token:RT_KEY},ref:joinRef,join_ref:joinRef});
      clearInterval(hb);hb=setInterval(function(){raw({topic:'phoenix',event:'heartbeat',payload:{},ref:String(++ref)})},25000)};
    ws.onmessage=function(e){var m;try{m=JSON.parse(e.data)}catch(x){return}
      if(m.event==='phx_reply'&&m.ref===joinRef){if(m.payload&&m.payload.status==='ok'){joined=true;onStatus&&onStatus(true);while(queue.length)raw(queue.shift())}else{onStatus&&onStatus(false)}}
      else if(m.event==='broadcast'&&m.payload&&m.payload.event==='m'){onMsg(m.payload.payload||{})}};
    ws.onclose=function(){joined=false;clearInterval(hb);onStatus&&onStatus(false);if(!closed)setTimeout(open,2000)};
    ws.onerror=function(){};
  }
  open();
  return{send:function(p){var o={topic:topic,event:'broadcast',payload:{type:'broadcast',event:'m',payload:p},ref:String(++ref),join_ref:joinRef};if(joined)raw(o);else{queue.push(o);if(queue.length>20)queue.shift()}},
    close:function(){closed=true;try{ws.close()}catch(e){}}};
}
