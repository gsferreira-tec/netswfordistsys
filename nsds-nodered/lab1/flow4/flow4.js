let max = context.get("max") || {temperature: 0, humidity:0, 
pm25: 0, pm10:0};

const f = msg.payload.fields || {};

for(const key of ["temperature", "humidity", "pm25", "pm10"]) {
    if(typeof f[key] == "number" && f[key] > max[key]) {
        max[key] = f[key];
    }
}

context.set("max", max);
msg.payload = max;
return msg;

// let TempCollection = context.get("TempCollection") || [];
// let HumCollection = context.get("HumCollection") || [];
// let Pm10Collection = context.get("Pm10Collection") || [];
// let Pm25Collection = context.get("Pm25Collection") || [];

// if(typeof msg.payload === "string"){
//     msg.payload = JSON.parse(msg.paylod);
// }

// if(msg.payload.fields.temperature !== undefined) {
//     TempCollection.push(msg.payload.fields.temperature);
// }
// if(msg.payload.fields.humidity !== undefined) {
//     HumCollection.push(msg.payload.fields.humidity);
// }
// if(msg.payload.fields.pm10 !== undefined) {
//     Pm10Collection.push(msg.payload.fields.pm10);
// }
// if(msg.payload.fields.pm25 !== undefined) {
//     Pm25Collection.push(msg.payload.fields.pm25);
// }

// context.set("TempCollection", TempCollection);
// context.set("HumCollection", HumCollection);
// context.set("Pm10Collection", Pm10Collection);
// context.set("Pm25Collection", Pm25Collection);

// let msgOutput = {
//     topic: "maxValue",
//     payload: {
//         maxTemp: TempCollection.length > 0
//             ? Math.max(...TempCollection)
//             : null,
//         maxHum: HumCollection.length > 0
//             ? Math.max(...HumCollection)
//             : null,
//         maxPm10: Pm10Collection.length > 0
//             ? Math.max(...Pm10Collection)
//             : null,
//         maxPm25: Pm25Collection.length > 0
//             ? Math.max(...Pm25Collection)
//             : null, 
//     }
// };

// return msgOutput;
