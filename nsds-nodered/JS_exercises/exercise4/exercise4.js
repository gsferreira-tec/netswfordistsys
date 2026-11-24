class AddressEntry {
    constructor(name, address, civicNo, zipCode) {
        this.name = name;
        this.address = address;
        this.civicNo = civicNo;
        this.zipCode = zipCode;
    }

    displayEntry() {
        console.log("Adress Entry: \n" + "\tName: " + this.name + "\n\tAddress: " + this.address + "\n\tCivic Number: " + this.civicNo + "\n\tZIP Code: " + this.zipCode)
    }
}

const readline = require('readline')
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})

rl.question("Provide the lookup address entry parameters (Name, Address, Civic Number, ZIP Code): ", function (answer) {
    const [name, addr, civicNo, zipCode] = answer.split(", ").map(String)
    const Entry = new AddressEntry(name, addr, civicNo, zipCode)
    Entry.displayEntry()
    rl.close()
})