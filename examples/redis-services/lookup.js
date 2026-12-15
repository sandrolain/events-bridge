const customerID = message.getMetadata("customer.id");
const customer = services.customerCache.get(customerID);

if (customer === null) {
  message.setMetadata("customer.lookup", "missing");
} else {
  message.setMetadata("customer.lookup", "found");
  message.setDataString(customer);
}
