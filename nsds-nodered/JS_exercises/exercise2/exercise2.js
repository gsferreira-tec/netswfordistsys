const readline = require('readline');
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})

rl.question("Provide the interval ['2-N']: ", function(interval) {
    let [first,last] = interval.split("-")
    let values = [];
    
    // filling the array with values in the interval
    let element = first;
    for(let i = 0; i <= (last-first); i++) {
        values.push(element);
        element++;
    }

    // console.log("Values are: " + values)
    primes = [];
    for(const value of values) {
        // console.log("Value " + value.index + " is " + value)
        for(let i = first; i <= value; i++) {
            // if(value % i == 0 && i != value) { // if value is divisable by one i less than value then we pass because it is not a prime
            if(value % i != 0) { // else if it is not divisable
                if(i == value - 1) { // and we reached the last iteration
                    primes.push(value); // push into the primes array
                }
            } else break;
        }
    } 

    console.log("Primes are: " + primes);
    rl.close();
})