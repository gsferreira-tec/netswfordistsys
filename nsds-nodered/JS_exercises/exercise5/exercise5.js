const readline = require('readline')
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})


const temperatures = []
let sum = 0

function ask() {
    

    rl.question("What is the next temperature value? [0 to stop] ", function (answer) {
        let temperature = Number(answer);

        if(temperature == 0) {
            rl.close();
            return; // to stop the function as well
        } else {
            temperatures.push(temperature)
        }


        // determine the max and min temperature values
        const maxValue = Math.max(...temperatures)
        const minValue = Math.min(...temperatures)

        // compute the avg
        sum += temperature
        let average = sum / temperatures.length
        display(maxValue, minValue, average)
        
        ask();
    })

}

function display(max, min, avg) {
    console.log(">> Average = " + avg + "\n\t(Min, Max) = (" + min + ", " + max + ")")
}

ask();

