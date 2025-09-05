const { Kafka } = require("kafkajs");
const nodemailer = require("nodemailer");

const kafka = new Kafka({
  clientId: "my-app",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "test-group" });

const transporter = nodemailer.createTransport({
  host: "smtp.gmail.com",
  port: 465,
  secure: true,
  auth: {
     user: "udaysolanki530@gmail.com",
    pass: "iclhqybrkqbppbcy", // wo 16-char wala
  },
});

(async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: "sendEmail-Topic", fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        const { type, name, email, OTPCode } = data;

        console.log(`📩 Received message: ${JSON.stringify(data)}`);

        let subject, html;

        if (type === "submit") {
          subject = "🎉 Form Submitted Successfully";
          html = `
            <h2>Hello ${name},</h2>
            <p>Thanks for submitting your form with email: <b>${email}</b>.</p>
            <p>Your OTP is: <b>${OTPCode}</b></p>
          `;
        } else if (type === "login") {
          subject = "🔐 Login OTP Verification";
          html = `
            <h2>Hello,</h2>
            <p>Your login attempt requires OTP verification.</p>
            <p>OTP for ${email}: <b>${OTPCode}</b></p>
          `;
        }

        const info = await transporter.sendMail({
          from: '"SAGE University Indore" <udaysolanki530@gmail.com>',
          to: email,
          subject,
          html,
        });

        console.log("✅ Email sent:", info.messageId);
      } catch (err) {
        console.error("❌ Error in consumer:", err);
      }
    },
  });
})();
