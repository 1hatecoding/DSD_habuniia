const config = {
  _id: "rs0",
  members: [
    { _id: 0, host: "mongo1:27017", priority: 2 },
    { _id: 1, host: "mongo2:27017", priority: 1 },
    { _id: 2, host: "mongo3:27017", priority: 1 }
  ]
};

function isInitialized() {
  try {
    const status = rs.status();
    return status && status.ok === 1;
  } catch (e) {
    return false;
  }
}

if (!isInitialized()) {
  print("Initiating MongoDB Replica Set 'rs0'...");
  rs.initiate(config);
} else {
  print("MongoDB Replica Set 'rs0' is already initialized.");
}

// Wait until a PRIMARY is elected (up to 60 seconds)
let attempts = 0;
while (attempts < 60) {
  try {
    const status = rs.status();
    const hasPrimary = status.members && status.members.some(m => m.stateStr === "PRIMARY");
    if (hasPrimary) {
      print("Replica Set 'rs0' is ready with a PRIMARY elected!");
      quit(0);
    }
  } catch (e) {
    // Still electing
  }
  sleep(1000);
  attempts++;
}

print("Timed out waiting for PRIMARY election in Replica Set 'rs0'.");
quit(1);
