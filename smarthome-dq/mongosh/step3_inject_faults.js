// Step 3. Damage 20% of the events (100 of 500) and record an answer key
use("SmartHome_Test");
db.clean_events.aggregate([
  { $setWindowFields: { sortBy: { Reading_ID: 1 }, output: { seq: { $documentNumber: {} } } } },
  { $out: "incoming" }
]);
db.answer_key.drop();
const F = {   // one update per fault type (Table III)
  missing_value:       [{ $unset: "Light_Lux" }],
  out_of_range:        [{ $set: { Temperature_C: 999.9 } }],
  type_string_num:     [{ $set: { Temperature_C: { $toString: "$Temperature_C" } } }],
  type_garbage:        [{ $set: { "Humidity_%": "ERR" } }],
  ts_string:           [{ $set: { DateTime: { $dateToString: { date: "$DateTime",
                                                             format: "%d/%m/%Y %H:%M:%S.%L" } } } }],
  ts_future:           [{ $set: { DateTime: { $dateAdd: { startDate: "$DateTime", unit: "day", amount: 2190 } } } }],
  energy_inconsistent: [{ $set: { "energy.Total_Energy_kWh": { $add: ["$energy.Total_Energy_kWh", 10] } } }],
  orphan_room:         [{ $set: { Room_ID: "R9999" } }],
  category_variant:    [{ $set: { Room: { $toUpper: "$Room" } } }],
  duplicate_exact: null, duplicate_conflict: null   // re-sent copies, added below
};
const types = Object.keys(F);
db.incoming.aggregate([{ $sample: { size: 100 } }]).toArray().forEach((d, i) => {
  const t = types[i % types.length];
  if (F[t]) db.incoming.updateOne({ _id: d._id }, F[t]);
  else db.incoming.insertOne({ ...d, _id: new ObjectId(), seq: 1000 + i,
    Temperature_C: t === "duplicate_conflict" ? d.Temperature_C + 1 : d.Temperature_C });
  db.answer_key.insertOne({ Reading_ID: d.Reading_ID, fault: t });
});
print("incoming", db.incoming.countDocuments(), "faults", db.answer_key.countDocuments());
