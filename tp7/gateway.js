// gateway.js
const { Kafka } = require('kafkajs');
const { WebSocketServer } = require('ws');

const KAFKA_BROKERS = ['localhost:9092'];
const KAFKA_CLIENT_ID = 'gateway';
const WS_PORT = 8080;

// --- Setup WebSocket Server ---
const wss = new WebSocketServer({ port: WS_PORT });

// Almacenamos clientes por userId
// (Una implementación simple: un cliente solo puede suscribirse a un ID)
const clients = new Map();

wss.on('connection', (ws) => {
    console.log('GATEWAY: Client connected');

    // El cliente debe enviar un mensaje de suscripción
    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message.toString());
            if (data.type === 'subscribe' && data.userId) {
                console.log(`GATEWAY: Client subscribed to userId: ${data.userId}`);
                // Guardamos el cliente asociado a ese userId
                clients.set(ws, data.userId);
            }
        } catch (e) {
            console.warn('GATEWAY: Invalid message from client', message.toString());
        }
    });

    ws.on('close', () => {
        console.log('GATEWAY: Client disconnected');
        clients.delete(ws); // Limpiar al desconectar
    });
});

console.log(`GATEWAY: WebSocket Server started on port ${WS_PORT}`);

// --- Setup Kafka Consumer ---
const kafka = new Kafka({
    clientId: KAFKA_CLIENT_ID,
    brokers: KAFKA_BROKERS,
});

const consumer = kafka.consumer({ groupId: 'gateway-group' });

const run = async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: 'txn.events', fromBeginning: true }); // [cite: 11, 39]
    console.log('GATEWAY: Kafka Consumer connected and subscribed');

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            try {
                const event = JSON.parse(message.value.toString());
                const targetUserId = event.userId;

                console.log(`GATEWAY: Received event ${event.type} for userId ${targetUserId}`);

                // Reenviar evento a clientes suscritos a ese userId [cite: 41, 42]
                for (const [ws, subscribedUserId] of clients.entries()) {
                    if (subscribedUserId === targetUserId && ws.readyState === ws.OPEN) {
                        ws.send(message.value.toString());
                    }
                }
            } catch (error) {
                console.error('GATEWAY: Error processing Kafka message', error);
            }
        },
    });
};

run().catch(console.error);