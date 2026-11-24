const dataStruct = []

// --- Functions created in exercise 3 -------------------------------------
function primeCheck(min, max) {
    
    // filling an array with values in the interval
    let values = [];
    let element = min;
    for(let i = min; i <= max; i++) {
        values.push(element)
        element++;
    }
    
    primes = [];
    for(const value of values) {
        // console.log("Value " + value.index + " is " + value)
        for(let i = min; i <= max; i++) {
            if(value % i != 0) { // else if it is not divisable
                if(i == value - 1) { // and we reached the last iteration
                    primes.push(value); // push into the primes array
                }
            } else break
        }
    }

    return primes;
}

function showPrimes(dataStruct) {
    for (const obj of dataStruct) {
        console.log("Primes for key " + obj.k + " are [" + obj.primes + "]") 
    }
}
// --- Functions created in exercise 3 -------------------------------------

const readline = require('readline')
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})

rl.question("Provide the interval ['2-N']: ", function(interval) {
    let [first,last] = interval.split("-")

    // need to cast the variables to numbers so that the comparisons work in the loops
    first = Number(first)
    last = Number(last)
    for (let i = first; i <= last; i++) {
        for (let j = i; j <= i; j++) {
            dataStruct.push({k: j, primes: primeCheck(first, j)})
        }
    }
    showPrimes(dataStruct)
    rl.close()
})
