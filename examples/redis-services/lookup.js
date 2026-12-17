const customerID = message.GetMetadata()["customer.id"];
if (customerID === undefined || customerID === null || String(customerID).trim() === "") {
  message.AddMetadata("customer.lookup", "invalid");
} else {
  const customer = services.customerCache.get(customerID);

  if (customer === null) {
    message.AddMetadata("customer.lookup", "missing");
  } else {
    message.AddMetadata("customer.lookup", "found");
    message.SetData(customer);
  }

  const cached = services.customerCache.get("customer:last-lookup");
  const lookupCount = cached === null ? 1 : Number(cached) + 1;
  services.customerCache.set("customer:last-lookup", String(lookupCount), 60);
  message.AddMetadata("customer.lookupCount", String(lookupCount));
}
