// Step 1. Copy the four collections of SmartHome2you into SmartHome_Test (the original is only read)
const src = db.getSiblingDB("SmartHome2you"), dst = db.getSiblingDB("SmartHome_Test");
for (const c of ["SensorReadings", "EnergyConsumption", "Room", "Home"]) {
  const docs = src[c].find().toArray();   // read the original
  dst[c].deleteMany({});                   // empty the test copy
  dst[c].insertMany(docs);                 // write the copy
  print(c, dst[c].countDocuments());
}
