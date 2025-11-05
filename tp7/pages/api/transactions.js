// pages/api/transactions.js
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';

const KAFKA_BROKERS = ['localhost:9092'];
const KAFKA_CLIENT_ID = 'api-producer';

// Importante: Inicializa Kafka fuera del handler para reutilizar la conexión
const kafka = new Kafka({
    clientId: KAFKA_CLIENT_ID,
    brokers: KAFKA_BROKERS,
});

const producer = kafka.producer();
let producerConnected = false;

async function getProducer() {
    if (!producerConnected) {
        await producer.connect();
        producerConnected = true;
    }
    return producer;
}

export default async function handler(req, res) {
    if (req.method !== 'POST') {
        return res.status(405).json({ message: 'Method Not Allowed' });
    }

    try {
        const { fromAccount, toAccount, amount, currency, userId } = req.body; // [cite: 61]

        // 1. Generar ID de transacción
        const transactionId = uuidv4(); // [cite: 14]

        // 2. Crear el "Event Envelope" [cite: 45-58]
        const event = {
            id: uuidv4(), // ID de este evento [cite: 46]
            type: 'txn.TransactionInitiated', // [cite: 47, 61]
            version: 1, // [cite: 50]
            ts: Date.now(), // [cite: 52]
            transactionId: transactionId, // [cite: 55]
            userId: userId, // [cite: 56]
            payload: { fromAccount, toAccount, amount, currency, userId }, // [cite: 57, 61]
        };

        // 3. Obtener productor y enviar a Kafka
        const kafkaProducer = await getProducer();
        await kafkaProducer.send({
            topic: 'txn.commands', // [cite: 10, 23]
            messages: [
                {
                    key: transactionId, // Usar transactionId como clave de partición [cite: 14]
                    value: JSON.stringify(event),
                },
            ],
        });

        console.log('API: TransactionInitiated event sent', event);

        // 4. Responder al cliente
        // Respondemos con 202 (Accepted) porque el procesamiento es asíncrono
        res.status(202).json({
            message: 'Transaction initiated',
            transactionId: transactionId,
            userId: userId
        });

    } catch (error) {
        console.error('API: Error sending to Kafka', error);
        res.status(500).json({ message: 'Internal server error' });
    }
}