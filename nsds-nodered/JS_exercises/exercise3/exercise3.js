const readline = require('readline');
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})

rl.question("Provide the interval ['2-N']: ", function(interval) {
    let [first,last] = interval.split("-")
    const primes = primeCheck(first, last)
    showPrimes(primes)
    rl.close();
})

function primeCheck(min, max) {
    
    // filling an array with values in the interval
    let values = [];
    let element = min;
    for(let i = 0; i <= (max-min); i++) {
        values.push(element);
        element++;
    }

    // console.log("Values are: " + values)
    primes = [];
    for(const value of values) {
        // console.log("Value " + value.index + " is " + value)
        for(let i = min; i <= value; i++) {
            if(value % i != 0) { // else if it is not divisable
                if(i == value - 1) { // and we reached the last iteration
                    primes.push(value); // push into the primes array
                }
            } else break;
        }
    }

    return primes;
}

function showPrimes(primes) {
    console.log("Primes are: " + primes);
}
