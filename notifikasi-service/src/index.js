const express = require("express");
const { Kafka } = require("kafkajs");

const app = express();

const kafka = new Kafka({
  clientId: "pesanan-service", // atau notifikasi-service
  brokers: [process.env.KAFKA_BROKER || "localhost:29092"],
});

const consumer = kafka.consumer({ groupId: "notifikasi-group" });

const run = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: "pesanan-topic", fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const data = JSON.parse(message.value.toString());
      console.log(`📩 Notifikasi: Pesanan baru dari ${data.nama} untuk produk ${data.produk}`);
    },
  });
};

run().catch(console.error);

app.listen(4001, () => {
  console.log("✅ Notifikasi Service berjalan di port 4001");
});
