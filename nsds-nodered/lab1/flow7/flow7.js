const current = msg.payload.now; //array with "now" data
const forecast = msg.payload.forecast; // array with "forecast" data
const currTime = current.time.slice(0,10);
// print the current UV idx
console.log("Current (" + currTime +  ") UV idx is " + current.uvi);

// print the mean for the rest of the day (from forecast)
const restOfDay = forecast.filter(item => item.time.slice(0,10) ===
currTime && item.time > current.time);
let sum = 0;
for(const item of restOfDay) sum += item.uvi; 
let mean =  sum / restOfDay.length;
node.warn(mean);

return msg;
