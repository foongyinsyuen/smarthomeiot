// Step 5. Count the results for one approach's collection
use("SmartHome_Test");
const ok = f => ({ $and: [{ $isNumber: "$" + f }, { $gte: ["$" + f, 0] }, { $lte: ["$" + f, 50] }] });
function score(coll) {
  return db[coll].aggregate([
    { $lookup: { from: "Room", localField: "Room_ID", foreignField: "Room_ID", as: "ref" } },
    { $set: { valid: { $and: [                                   // the validity rules (Section III)
      { $eq: [{ $type: "$DateTime" }, "date"] },
      { $gte: ["$DateTime", ISODate("2020-01-01")] }, { $lte: ["$DateTime", ISODate("2026-12-31")] },
      { $isNumber: "$Temperature_C" }, { $gte: ["$Temperature_C", -10] }, { $lte: ["$Temperature_C", 50] },
      { $isNumber: "$Humidity_%" }, { $gte: ["$Humidity_%", 0] }, { $lte: ["$Humidity_%", 100] },
      { $isNumber: "$Light_Lux" }, { $gte: ["$Light_Lux", 0] }, { $lte: ["$Light_Lux", 100000] },
      { $in: ["$Room", ["Bedroom", "Bathroom", "Living Room", "Kitchen"]] },
      { $in: ["$Motion_Sensor", ["Active", "Inactive"]] },
      { $gt: [{ $size: "$ref" }, 0] },
      ok("energy.Appliance_Usage_kWh"), ok("energy.HVAC_Usage_kWh"), ok("energy.Water_Heater_kWh"),
      { $isNumber: "$energy.Total_Energy_kWh" },
      { $lte: [{ $abs: { $subtract: ["$energy.Total_Energy_kWh", { $add: ["$energy.Appliance_Usage_kWh",
          "$energy.HVAC_Usage_kWh", "$energy.Water_Heater_kWh"] }] } }, 0.011] } ] } } },
    { $group: { _id: null, stored: { $sum: 1 }, broken: { $sum: { $cond: ["$valid", 0, 1] } },
                ids: { $addToSet: "$Reading_ID" },
                goodIds: { $addToSet: { $cond: ["$valid", "$Reading_ID", "$$REMOVE"] } } } },
    { $project: { _id: 0, stored: 1,
        invalid: { $add: ["$broken", { $subtract: ["$stored", { $size: "$ids" }] }] },   // + extra copies
        complete: { $size: "$goodIds" } } },
    { $set: { invalidPct: { $round: [{ $multiply: [{ $divide: ["$invalid", "$stored"] }, 100] }, 2] },
              completePct: { $round: [{ $multiply: [{ $divide: ["$complete", 500] }, 100] }, 2] } } }
  ]).toArray()[0];
}
for (const c of ["A_readings", "B_readings", "C_readings"]) print(c, JSON.stringify(score(c)));
