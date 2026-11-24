//console.log("Temperature is " + msg.payload);

let temp = msg.payload.tempc;
let hum = msg.payload.humidity;

let prevTemp = context.get("temperature");
let prevHum = context.get("humidity");

context.set("temperature", temp);
context.set("humidity", hum);

if(msg.payload.tempc < 5) {
    console.log("Temperature is higher than 5:" + msg.payload.tempc);
    console.log("HIGH")
} else if (msg.payload.tempc > 8) {
    console.log("Temperature is lower than 8:" + msg.payload.tempc);
    console.log("LOW")
}

if(prevTemp == undefined || prevHum == undefined) {
    return;
}


function compare(now, before) {
    if(now < before) return "low";
    if(now > before) return "high";
    return "equals";
}

let msgTemp = {
    topic: "temperature",
    payload: compare(temp, prevTemp)    
}

let humTemp = {
    topic: "humidity",
    payload: compare(hum, prevHum)
}

return [msgTemp, humTemp];
