const rawCustomerID = message.GetMetadata()["customer.id"];
const customerID = String(rawCustomerID).trim();
if (rawCustomerID === undefined || rawCustomerID === null || customerID === "" || !isFinite(Number(customerID))) {
  message.AddMetadata("customer.lookup", "invalid");
} else {
  const rows = services.customerDb.query("customerById", { id: Number(customerID) });

  message.AddMetadata("customer.lookup", rows.length === 0 ? "missing" : "found");
  message.SetData(JSON.stringify(rows));
}
