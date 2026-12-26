// Step 2. Turn each reading and its energy record into one event, as a gateway would send it
use("SmartHome_Test");
db.SensorReadings.aggregate([
  { $lookup: { from: "EnergyConsumption", localField: "Reading_ID",
               foreignField: "Reading_ID", as: "e" } },
  { $set: { energy: { $first: "$e" } } },
  { $unset: ["_id", "e", "energy._id", "energy.Reading_ID"] },
  { $sort: { Reading_ID: 1 } },
  { $out: "clean_events" }
]);
print("clean_events", db.clean_events.countDocuments());
