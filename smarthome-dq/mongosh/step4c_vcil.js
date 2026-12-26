// Step 4c. Approach C (VCIL, strict): check, repair or quarantine every event BEFORE storage
use("SmartHome_Test");
const ROOMS = ["Bedroom", "Bathroom", "Living Room", "Kitchen"], MOTION = ["Active", "Inactive"];
const num = f => ({ $convert: { input: "$" + f, to: "double", onError: null, onNull: null } });
const canon = (f, list) => ({ $first: { $filter: { input: list, cond: {
  $eq: [{ $toLower: "$$this" }, { $toLower: { $trim: { input: { $ifNull: ["$" + f, ""] } } } }] } } } });
const inRange = (x, lo, hi) => ({ $and: [{ $ne: [x, null] }, { $gte: [x, lo] }, { $lte: [x, hi] }] });
const isText = f => ({ $eq: [{ $type: "$" + f }, "string"] });

db.incoming.aggregate([
  // (1) remember each event exactly as received
  { $set: { raw: { $unsetField: { field: "seq",
                                  input: { $unsetField: { field: "_id", input: "$$ROOT" } } } } } },
  // (2) duplicates: find the first event with the same Reading_ID
  { $setWindowFields: { partitionBy: "$Reading_ID", sortBy: { seq: 1 }, output: {
      first: { $first: "$raw", window: { documents: ["unbounded", "current"] } },
      firstSeq: { $first: "$seq", window: { documents: ["unbounded", "current"] } } } } },
  // (3) referential check: does this Room_ID exist in Room?
  { $lookup: { from: "Room", localField: "Room_ID", foreignField: "Room_ID", as: "roomRef" } },
  // (4) repair what can be repaired exactly: text -> number/date, letter case
  { $set: {
      T: num("Temperature_C"), H: num("Humidity_%"), L: num("Light_Lux"),
      DT: { $cond: [{ $eq: [{ $type: "$DateTime" }, "date"] }, "$DateTime",
            { $dateFromString: { dateString: "$DateTime", format: "%d/%m/%Y %H:%M:%S.%L",
                                 onError: null, onNull: null } }] },
      R: canon("Room", ROOMS), M: canon("Motion_Sensor", MOTION),
      a: num("energy.Appliance_Usage_kWh"), h: num("energy.HVAC_Usage_kWh"), w: num("energy.Water_Heater_kWh"),
      tot: num("energy.Total_Energy_kWh") } },
  { $set: { sum: { $round: [{ $add: ["$a", "$h", "$w"] }, 2] } } },
  // (5) rules: every check must pass, otherwise quarantine
  { $set: { status: { $switch: { branches: [
      { case: { $ne: ["$seq", "$firstSeq"] },                          // re-sent event
        then: { $cond: [{ $eq: ["$raw", "$first"] }, "dropped", "quarantined"] } },
      { case: { $not: { $and: [
          inRange("$DT", ISODate("2020-01-01"), ISODate("2026-12-31")),   // timeliness
          { $in: ["$R", ROOMS] }, { $in: ["$M", MOTION] },                   // categories
          { $gt: [{ $size: "$roomRef" }, 0] },                               // room exists
          inRange("$T", -10, 50), inRange("$H", 0, 100), inRange("$L", 0, 100000),
          inRange("$a", 0, 50), inRange("$h", 0, 50), inRange("$w", 0, 50) ] } },
        then: "quarantined" },
      { case: { $or: [isText("DateTime"), isText("Temperature_C"), isText("Humidity_%"),
                      isText("Light_Lux"),
                      { $ne: ["$R", "$Room"] }, { $ne: ["$M", "$Motion_Sensor"] },
                      { $not: inRange("$tot", { $subtract: ["$sum", 0.011] }, { $add: ["$sum", 0.011] }) }] },
        then: "repaired" } ],
      default: "stored" } } } },
  // (6) the cleaned document that would be stored
  { $set: { totalOk: inRange("$tot", { $subtract: ["$sum", 0.011] }, { $add: ["$sum", 0.011] }) } },
  { $set: { doc: { Reading_ID: "$Reading_ID", DateTime: "$DT", Temperature_C: "$T", "Humidity_%": "$H",
      Light_Lux: "$L", Motion_Sensor: "$M", Room: "$R", Room_ID: "$Room_ID",
      energy: { Appliance_Usage_kWh: "$a", HVAC_Usage_kWh: "$h", Water_Heater_kWh: "$w",
        Total_Energy_kWh: { $cond: ["$totalOk", "$tot", "$sum"] },
        Energy_ID: "$energy.Energy_ID" } } } },
  { $project: { _id: 0, seq: 1, status: 1, doc: 1, raw: 1 } },
  { $out: "C_decisions" }
]);
// (7) route: passed or repaired -> C_readings, failed -> C_quarantine, exact re-sends dropped
db.C_decisions.aggregate([{ $match: { status: { $in: ["stored", "repaired"] } } },
                          { $replaceWith: "$doc" }, { $out: "C_readings" }]);
db.C_decisions.aggregate([{ $match: { status: "quarantined" } }, { $replaceWith: "$raw" }, { $out: "C_quarantine" }]);
db.C_decisions.aggregate([{ $group: { _id: "$status", n: { $sum: 1 } } }, { $sort: { _id: 1 } }])
  .forEach(d => print(d._id, d.n));
