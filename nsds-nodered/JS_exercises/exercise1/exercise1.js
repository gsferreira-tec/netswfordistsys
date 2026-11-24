const date = new Date();

//  ** Notes ** :   date.getDate() // to get the current day - getDay returns the wrong day
//                  date.getMonth() + 1; // starts at 0 so add 1 for the correct month (11 when this was written)
//                  date.getYear() + 1900; //return current - 1900
const today = {day: date.getDate(), month: date.getMonth() + 1, year: date.getYear() + 1900}

console.log("Todays date is (dd-mm-yyyy): " + today.day + "-" + today.month + "-" + today.year);

const readline = require('readline');
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})

rl.question("When is you birthday? (dd-mm-yyyy) Ans.: ", function(birthday) {
    const [day, month, year] = birthday.split("-");
    const daysOld = (today.year - year) * 365 + (today.month - month) * 30 + (today.day - day);
    console.log("Wow! You are " + daysOld + " days old!");
    rl.close();
})
