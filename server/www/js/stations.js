(function(){
"use strict";
var $=function(i){return document.getElementById(i)},data=null,wanted="";
var WHY={carrier:"The satellite sent only a bare radio wave",empty:"The satellite sent empty frames",clock:"The clock of the satellite was wrong, no picture"};
function el(tag,text,cls){var e=document.createElement(tag);if(text!==undefined&&text!==null)e.textContent=text;if(cls)e.className=cls;return e}
function when(t){return new Date(t).toLocaleString("en-GB",{timeZone:"UTC",day:"numeric",month:"short",hour:"2-digit",minute:"2-digit"})}
function load(u){return fetch(u,{cache:"no-cache"}).then(function(r){if(!r.ok)throw r.status;return r.json()})}
function bar(share){
 var td=el("td",null,"share"),b=el("span",null,"track"),i=el("i");
 if(share===null||share===undefined){td.textContent="";return td}
 i.style.width=share+"%";b.append(i);b.setAttribute("aria-hidden","true");td.append(b,el("b",share+"%"));return td
}
function rows(id,list,name){
 var t=$(id);t.textContent="";
 list.forEach(function(g){var r=el("tr"),h=el("th",name(g));h.scope="row";r.append(h,bar(g.share),el("td",g.heard+" of "+g.passes));t.append(r)})
}
function tile(name,value,more,link){
 var d=el("div"),v=el("dd");if(link){var a=el("a",value);a.href=link;v.append(a)}else v.textContent=value;
 d.append(el("dt",name),v);if(more)d.append(el("dd",more,"dim"));$("tiles").append(d)
}
function show(){
 var p=data.periods[$("days").value];$("tiles").textContent="";
 $("groups").hidden=!p.passes;$("last").hidden=!data.recent.length;
 if(!p.passes)$("msg").textContent="No passes in this period yet.";
 else{
  $("msg").textContent=p.passes+" passes since "+new Date(Math.max(new Date(data.since),Date.now()-864e5*$("days").value)).toLocaleDateString("en-GB",{timeZone:"UTC",day:"numeric",month:"long",year:"numeric"})+".";
  tile("Passes heard",Math.round(100*p.heard/p.passes)+"%",p.heard+" of "+p.passes);
  tile("Average share of all frames",p.share+"%","passes without a single frame included");
  if(p.best)tile("Best pass",p.best.share+"%",when(p.best.start)+", up to "+p.best.up+"\u00b0",p.best.id&&"./#"+p.best.id);
  if(p.lowest!==null)tile("Lowest pass heard",p.lowest+"\u00b0","highest point above the horizon");
  if(p.recovered)tile("Saved by a second try",p.recovered.toLocaleString("en-US"),"frames, after removing interference");
  if(p.faults)tile("Not counted",String(p.faults),p.faults===1?"pass without data from the satellite":"passes without data from the satellite")
 }
 rows("heights",p.heights,function(g){return g.from+"\u2013"+g.to+"\u00b0"});
 rows("satellites",p.satellites,function(g){return"METEOR-M N2-"+g.sat});
 var t=$("recent");t.textContent="";
 data.recent.forEach(function(e){
  var r=el("tr"),h=el("th");h.scope="row";
  if(e.id){var a=el("a",when(e.start));a.href="./#"+e.id;h.append(a)}else h.textContent=when(e.start);
  var note=e.satellite||e.fault==="clock"||e.fault==="empty"?WHY[e.fault]||"The satellite sent no data":e.recovered?e.recovered.toLocaleString("en-US")+" frames from a second try":e.share?"":"Nothing heard";
  r.append(h,el("td","N2-"+e.sat),el("td",e.up+"\u00b0"),bar(e.satellite?null:e.share),el("td",note));t.append(r)})
}
function open_(id){
 wanted=id;
 return load("data/stats/"+id+".json").then(function(d){if(wanted!==id)return;data=d;show()}).catch(function(){
  if(wanted!==id)return;data=null;$("tiles").textContent="";$("groups").hidden=$("last").hidden=true;
  $("msg").textContent="No statistics for this station yet. They start with its next pass."})
}
load("data/stations.json").then(function(l){
 if(!l.length){$("msg").textContent="No station has sent anything yet.";return}
 l.sort(function(a,b){return a.id<b.id?-1:1}).forEach(function(s){var o=el("option",s.id+(s.antenna?", "+s.antenna:""));o.value=s.id;$("station").append(o)});
 var id=location.hash.slice(1).toUpperCase();if(!l.some(function(s){return s.id===id}))id=l.slice().sort(function(a,b){return a.last<b.last?1:-1})[0].id;
 $("station").value=id;
 $("station").addEventListener("change",function(){history.replaceState(null,"","#"+this.value);open_(this.value)});
 $("days").addEventListener("change",function(){if(data)show()});
 return open_(id)
}).catch(function(){$("msg").textContent="The statistics could not be loaded. Reload the page to try again."});
load("data/faults.json").then(function(l){
 l.slice(0,10).forEach(function(f){$("faults").append(el("li","METEOR-M N2-"+f.sat+", "+when(f.start)+" UTC: "+WHY[f.fault].toLowerCase()))});
}).catch(function(){});
})();
