if (msg.payload.content=="What's your name?") {
    msg.payload.content = "I am the NSDS Telegram Bot!";
    delete msg.ts;
    delete msg.transport;
    msg.payload.inbound = false;
    msg.payload.fallback = null;
    return [msg, null, null, null];
} else if(msg.payload.content.startsWith("My name is")) {
    let username = msg.payload.content.substring(11);
    msg.payload.content = "Hello " + username +"!";
    delete msg.ts;
    delete msg.transport;
    msg.payload.inbound = false;
    msg.payload.fallback = null;
    let fileMsg = {
    payload: username,
    };
    return [msg, null, null, fileMsg];
} else if(msg.payload.content=="What is the temperature in Milan?") {
    delete msg.ts;
    delete msg.transport;
    msg.payload.inbound = false;
    msg.payload.fallback = null;
    return [null, msg, null, null];
} else if (msg.payload.content == "What is the temperature in Rome?") {
    delete msg.ts;
    delete msg.transport;
    msg.payload.inbound = false;
    msg.payload.fallback = null;
    return [null, null, msg, null];
}
 else {
    msg.payload.content = "I don't get what you're asking...";
    delete msg.ts;
    delete msg.transport;
    msg.payload.inbound = false;
    msg.payload.fallback = null;
    return [msg, null, null, null];
}
