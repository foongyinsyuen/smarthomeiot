// Step 4a. Approach A: store every event as received (no checks)
use("SmartHome_Test");
db.incoming.aggregate([{ $sort: { seq: 1 } }, { $unset: ["_id", "seq"] }, { $out: "A_readings" }]);
print("A stored", db.A_readings.countDocuments());

// Step 4b. Approach B: MongoDB's own $jsonSchema validator + unique index
const NUM = ["double", "int", "long", "decimal"];
const range = (lo, hi) => ({ bsonType: NUM, minimum: lo, maximum: hi });
const schema = { $jsonSchema: { bsonType: "object",
  required: ["Reading_ID", "DateTime", "Temperature_C", "Humidity_%", "Light_Lux",
             "Motion_Sensor", "Room", "Room_ID", "energy"],
  properties: {
    Reading_ID: { bsonType: "string", pattern: "^RD[0-9]+$" },
    DateTime: { bsonType: "date" },
    Temperature_C: range(-10, 50), "Humidity_%": range(0, 100), Light_Lux: range(0, 100000),
    Motion_Sensor: { enum: ["Active", "Inactive"] },
    Room: { enum: ["Bedroom", "Bathroom", "Living Room", "Kitchen"] },
    Room_ID: { bsonType: "string", pattern: "^R[0-9]+$" },
    energy: { bsonType: "object",
      required: ["Appliance_Usage_kWh", "HVAC_Usage_kWh", "Water_Heater_kWh", "Total_Energy_kWh", "Energy_ID"],
      properties: { Appliance_Usage_kWh: range(0, 50), HVAC_Usage_kWh: range(0, 50),
                    Water_Heater_kWh: range(0, 50), Total_Energy_kWh: range(0, 150) } } } } };
db.B_readings.drop();
db.createCollection("B_readings", { validator: schema, validationAction: "error" });
db.B_readings.createIndex({ Reading_ID: 1 }, { unique: true });
const events = db.incoming.find({}, { _id: 0, seq: 0 }).sort({ seq: 1 }).toArray();
let rejected = 0;
try { db.B_readings.insertMany(events, { ordered: false }); }
catch (e) { rejected = e.writeErrors.length; }
print("B stored", db.B_readings.countDocuments(), "rejected", rejected);
