import { Consumer, EachMessagePayload, Kafka, KafkaConfig } from "kafkajs";
import { MessageBroker } from "../types/broker";
import { createNotificationTransport } from "../factories/notification-factory";
import { handleOrderHtml, handleOrderText } from "../handlers/orderHandler";
import config from "config"
import fs from "fs";
import logger from "./logger";
import { OrderEvents } from "../types";

function buildSsl(): KafkaConfig["ssl"] {
    if (config.has("kafka.ssl.caPath")) {
        try {
            const caPath = config.get<string>("kafka.ssl.caPath");
            if (caPath) return { ca: [fs.readFileSync(caPath, "utf-8")] };
        } catch {
            // fall through to ssl:true (public CA, e.g. Confluent)
        }
    }
    return true;
}

function buildSasl(): KafkaConfig["sasl"] {
    const mechanism = config.has("kafka.sasl.mechanism")
        ? config.get<string>("kafka.sasl.mechanism")
        : "plain";
    const username = config.get<string>("kafka.sasl.username");
    const password = config.get<string>("kafka.sasl.password");
    if (mechanism === "scram-sha-256") return { mechanism: "scram-sha-256", username, password };
    if (mechanism === "scram-sha-512") return { mechanism: "scram-sha-512", username, password };
    return { mechanism: "plain", username, password };
}

const MAX_MESSAGE_SIZE = 100 * 1024
const ALLOWED_EVENTS = new Set(Object.values(OrderEvents))
const EMAIL_REGEX = /^[^\s@]+@[^\s@]+\.[^\s@]+$/

const isPlainObject = (value: unknown): value is Record<string, unknown> =>
    typeof value === "object" && value !== null && !Array.isArray(value)

const extractEmail = (order: unknown): string | null => {
    if (!isPlainObject(order) || !isPlainObject(order.data)) return null
    const customer = order.data.customerId
    if (!isPlainObject(customer)) return null
    const email = customer.email
    if (typeof email !== "string") return null
    const trimmed = email.trim()
    if (!trimmed || trimmed.length > 254 || !EMAIL_REGEX.test(trimmed)) return null
    return trimmed
}

export class KafkaBroker implements MessageBroker {
  private consumer: Consumer;

  constructor(clientId: string, brokers: string[]) {
    let kafkaConfig: KafkaConfig = ({ clientId, brokers });

    if (process.env.NODE_ENV === "production"){
            kafkaConfig = {
                ...kafkaConfig,
                ssl: buildSsl(),
                connectionTimeout: 450000,
                sasl: buildSasl()
            }
        }

    const kafka = new Kafka(kafkaConfig);
    this.consumer = kafka.consumer({ groupId: clientId });
  }

  /**
   * Connect the consumer
   */
  async connectConsumer() {
    await this.consumer.connect();
  }

  /**
   * Disconnect the consumer
   */
  async disconnectConsumer() {
    await this.consumer.disconnect();
  }

  async consumeMessage(topics: string[], fromBeginning: boolean = false) {
    await this.consumer.subscribe({ topics, fromBeginning });

    await this.consumer.run({
      eachMessage: async ({
        topic,
        partition,
        message,
      }: EachMessagePayload) => {
        if (topic !== "order" || !message.value) return
        if (message.value.length > MAX_MESSAGE_SIZE) {
          logger.warn("Skipping oversized order message", { topic, partition })
          return
        }
        try {
          const order: unknown = JSON.parse(message.value.toString())
          if (!isPlainObject(order)) return
          const eventType = order.event_type
          if (typeof eventType !== "string" || !ALLOWED_EVENTS.has(eventType as OrderEvents)) {
            return
          }

          const recipient = extractEmail(order)
          if (!recipient) {
            logger.warn("Skipping notification without valid customer email", {
              topic,
              partition,
            })
            return
          }

          const transport = createNotificationTransport("mail")
          await transport.send({
            to: recipient,
            subject: "Order Updates.",
            text: handleOrderText(order),
            html: handleOrderHtml(order),
          })
        } catch (err) {
          logger.error("Failed to process order notification", {
            topic,
            partition,
            error: err instanceof Error ? err.message : String(err),
          })
        }
      },
    });
  }
}
