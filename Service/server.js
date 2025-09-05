const express = require("express");
const app = express();
const port = 8000;
const cors = require("cors");
const { Kafka } = require("kafkajs");

app.use(cors());
app.use(express.json());

const kafka = new Kafka({
  clientId: "my-app",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();

(async () => {
  await producer.connect(); // 👈 Ek hi baar connect karna
  console.log("✅ Kafka Producer connected");
})();

app.post("/submit", async (req, res) => {
  const { name, email, OTPCode } = req.body;

  await producer.send({
    topic: "sendEmail-Topic",
    messages: [{ value: JSON.stringify({ type: "submit", name, email, OTPCode }) }],
  });

  console.log(`📨 Submit: ${name}, ${email}, ${OTPCode}`);
  res.status(201).json({ message: "Details received, Kafka message sent" });
});

app.post("/login", async (req, res) => {
  const { email, OTPCode } = req.body;

  await producer.send({
    topic: "sendEmail-Topic",
    messages: [{ value: JSON.stringify({ type: "login", email, OTPCode }) }],
  });

  console.log(`📨 Login: ${email}, ${OTPCode}`);
  res.status(201).json({ message: "Login details received, Kafka message sent" });
});

app.listen(port, () => {
  console.log(`🚀 Server running on port ${port}`);
});
