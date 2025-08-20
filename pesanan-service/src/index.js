const express = require("express");
const { Kafka } = require("kafkajs");

const app = express();
app.use(express.json());

// Kafka setup
const kafka = new Kafka({
  clientId: "pesanan-service", // atau notifikasi-service
  brokers: [process.env.KAFKA_BROKER || "localhost:29092"],
});

const producer = kafka.producer();

app.post("/pesan", async (req, res) => {
  const { nama, produk } = req.body;

  await producer.connect();
  await producer.send({
    topic: "pesanan-topic",
    messages: [{ value: JSON.stringify({ nama, produk }) }],
  });

  res.json({ status: "Pesanan diterima", data: { nama, produk } });
});

app.listen(4000, () => {
  console.log("✅ Pesanan Service berjalan di port 4000");
});
