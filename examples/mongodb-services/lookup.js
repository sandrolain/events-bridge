const name = message.GetMetadata()["customer.name"];
if (name === undefined || name === null || String(name).trim() === "") {
  message.AddMetadata("customer.status", "missing-name");
} else {
  const rows = services.customerRead.query("customerByName", {name: String(name)});
  let result;
  if (rows.length === 0) {
    result = services.customerWrite.exec("addCustomer", {name: String(name)});
    message.AddMetadata("customer.status", "added");
  } else {
    result = services.customerWrite.exec("renameCustomer", {
      oldName: String(name),
      newName: String(name) + " (verified)"
    });
    message.AddMetadata("customer.status", "renamed");
  }
  message.SetData(JSON.stringify({customers: rows, result: result}));
}
