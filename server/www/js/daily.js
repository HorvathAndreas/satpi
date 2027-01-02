(function(){
"use strict";
var $=function(i){return document.getElementById(i)},all=[],days=[],day=null,kind="day",timer=null,step=0,films=[];
var NAMES={day:"Daylight",night:"Night",film:"Time-lapse"};
function el(tag,text){var e=document.createElement(tag);if(text!==undefined)e.textContent=text;return e}
function clock(t){return new Date(t).toLocaleTimeString("en-GB",{timeZone:"UTC",hour:"2-digit",minute:"2-digit"})}
function long_(d){return new Date(d+"T12:00:00Z").toLocaleDateString("en-GB",{timeZone:"UTC",day:"numeric",month:"long",year:"numeric"})}
function file(name){return"maps/"+day.region.replace(/ /g,"-")+"/"+day.date+"/"+name+".webp?"+day.version}
function stop(){clearInterval(timer);timer=null;$("play").textContent="Play"}
function frame(i){
 var p=day.film[i];step=i;$("at").value=i;
 $("sheet").src=$("open").href=file(p.id);$("sheet").alt="Infrared map of "+day.region+" after the pass at "+clock(p.start)+" UTC";
 $("time").textContent=clock(p.start)+" UTC, N2-"+p.sat;$("at").setAttribute("aria-valuetext",$("time").textContent)
}
function show(k){
 stop();kind=k;$("player").hidden=k!=="film";$("sheet").hidden=false;$("sheet").width=day.width;$("sheet").height=day.height;
 var list=day[k],c=$("caption");c.textContent=NAMES[k]+" map of "+day.region+", "+long_(day.date)+", from "+list.length+(list.length===1?" pass: ":" passes: ");
 list.forEach(function(p,i){var a=el("a",clock(p.start));a.href="./#"+p.id;c.append(i?", ":"",a)});c.append(" UTC.");
 if(k==="film"){films=list.map(function(p){var i=new Image();i.src=file(p.id);return i});$("at").max=list.length-1;frame(0)}
 else{$("sheet").src=$("open").href=file(k);$("sheet").alt=NAMES[k]+" map of "+day.region+", "+long_(day.date)}
}
function open_(date){
 var i=Math.max(0,days.findIndex(function(d){return d.date===date}));day=days[i];$("date").value=day.date;
 $("older").disabled=i>=days.length-1;$("newer").disabled=i<=0;
 var box=$("kinds"),kinds=["day","night","film"].filter(function(k){return day[k]});box.querySelectorAll("label").forEach(function(l){l.remove()});
 if(kinds.indexOf(kind)<0)kind=kinds[0];
 kinds.forEach(function(k){var l=el("label"),r=el("input");r.type="radio";r.name="kind";r.value=k;r.checked=k===kind;r.addEventListener("change",function(){show(k)});l.append(r,el("span",NAMES[k]));box.append(l)});
 show(kind)
}
function region(name){
 days=all.filter(function(d){return d.region===name});var s=$("date");s.textContent="";
 days.forEach(function(d){var o=el("option",long_(d.date));o.value=d.date;s.append(o)})
}
function go(by){var i=days.indexOf(day)+by;if(days[i])choose(days[i].date)}
function choose(date){open_(date);history.replaceState(null,"","#"+day.date)}
$("play").addEventListener("click",function(){
 if(timer)return stop();
 $("play").textContent="Pause";if(step>=day.film.length-1)frame(0);
 timer=setInterval(function(){if(step>=day.film.length-1)stop();else frame(step+1)},900)});
$("at").addEventListener("input",function(){stop();frame(+this.value)});
$("older").addEventListener("click",function(){go(1)});$("newer").addEventListener("click",function(){go(-1)});
$("date").addEventListener("change",function(){choose(this.value)});
fetch("data/maps.json",{cache:"no-cache"}).then(function(r){if(!r.ok)throw r.status;return r.json()}).then(function(l){
 all=l;if(!l.length){$("caption").textContent="The first map comes after the next pass.";return}
 var names=[],saved="";l.forEach(function(d){if(names.indexOf(d.region)<0)names.push(d.region)});names.sort();
 names.forEach(function(n){$("region").append(el("option",n))});$("region-label").hidden=names.length<2;
 try{saved=localStorage.getItem("region")||""}catch(e){}
 if(names.indexOf(saved)<0)saved=l[0].region;$("region").value=saved;
 $("region").addEventListener("change",function(){var d=day.date;try{localStorage.setItem("region",this.value)}catch(e){}region(this.value);open_(d)});
 region(saved);open_(location.hash.slice(1))
}).catch(function(){$("caption").textContent="The maps could not be loaded. Reload the page to try again."});
})();
