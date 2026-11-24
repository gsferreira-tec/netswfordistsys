console.log("Weather parameters: " + msg.payload);
const pollen = msg.payload.current;
msg.payload = pollen.time +  
    " alder = " + pollen.alder_pollen + 
    " birch = " + pollen.birch_pollen +
    " grass = " + pollen.grass_pollen + 
    " mugwort = " + pollen.mugwort_pollen + 
    " olive = " + pollen.olive_pollen + 
    " ragweed = " + pollen.ragweed_pollen
    ;
return msg;
