const item = message.GetMetadata()["order.item"];
if (item === undefined || item === null || String(item).trim() === "") {
  message.AddMetadata("order.status", "missing-item");
} else {
  const previous = services.requestCounter.get("requests");
  const count = previous === null ? 1 : Number(previous) + 1;
  services.requestCounter.set("requests", String(count), 3600);
  services.orderWrite.exec("addOrder", {item: String(item)});
  const rows = services.orderRead.query("listOrders", {});
  message.AddMetadata("order.status", "stored");
  message.SetData(JSON.stringify(rows));
}
