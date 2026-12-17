db = db.getSiblingDB("events");
db.customers.insertMany([
  {name: "Ada Lovelace", city: "London"},
  {name: "Grace Hopper", city: "Arlington"}
]);
