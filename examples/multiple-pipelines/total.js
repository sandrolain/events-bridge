const order = JSON.parse(String.fromCharCode.apply(null, message.GetData()));
const total = order.items.reduce((sum, item) => sum + item.price * item.quantity, 0);
message.SetData(JSON.stringify({ id: order.id, total: total }));
