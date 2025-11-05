// orchestrator.js
const { Kafka } = require('kafkajs');
const { v4: uuidv4 } = require('uuid');

const KAFKA_BROKERS = ['localhost:9092'];
const KAFKA_CLIENT_ID = 'orchestrator';

const kafka = new Kafka({
    clientId: KAFKA_CLIENT_ID,
    brokers: KAFKA_BROKERS,
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'orchestrator-group' });

// Función helper para crear y enviar eventos
const sendEvent = async (type, originalEvent, payload) => {
    const event = {
        id: uuidv4(), // ID del nuevo evento [cite: 46]
        type: type, // ej: "txn.FundsReserved" [cite: 47]
        version: 1, // [cite: 50]
        ts: Date.now(), // [cite: 52]
        transactionId: originalEvent.transactionId, // Clave de partición [cite: 14, 55]
        userId: originalEvent.userId, // [cite: 56]
        payload: payload, // [cite: 57]
        correlationId: originalEvent.id, // ID del evento que disparó este [cite: 58]
    };

    console.log(`ORCHESTRATOR: Emitting event ${type}`, event);
    await producer.send({
        topic: 'txn.events',
        messages: [{ key: event.transactionId, value: JSON.stringify(event) }],
    });
};

const run = async () => {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({ topic: 'txn.commands', fromBeginning: true }); // 

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            let event;
            try {
                event = JSON.parse(message.value.toString());
                console.log(`ORCHESTRATOR: Received command: ${event.type}`, event);

                // 1. Emitir FundsReserved [cite: 25]
                await sendEvent('txn.FundsReserved', event, { ok: true, holdId: uuidv4(), amount: event.payload.amount }); // [cite: 62]

                // 2. Chequeo de fraude simulado [cite: 30]
                const risk = Math.random() > 0.1 ? 'LOW' : 'HIGH'; // 90% LOW, 10% HIGH

                if (risk === 'LOW') { // [cite: 31]
                    // 3. Emitir FraudChecked LOW [cite: 32]
                    await sendEvent('txn.FraudChecked', event, { risk: 'LOW' }); // [cite: 63]

                    // 4. Emitir Committed [cite: 34]
                    await sendEvent('txn.Committed', event, { ledgerTxId: uuidv4() }); // [cite: 64]

                    // 5. Emitir Notified [cite: 36]
                    await sendEvent('txn.Notified', event, { channels: ['email', 'push'] }); // [cite: 66]

                } else { // RIESGO ALTO [cite: 33]
                    // 3. Emitir FraudChecked HIGH [cite: 35]
                    await sendEvent('txn.FraudChecked', event, { risk: 'HIGH' }); // [cite: 63]

                    // 4. Emitir Reversed (Rollback) [cite: 37]
                    await sendEvent('txn.Reversed', event, { reason: 'High fraud risk detected' }); // [cite: 65]
                }

            } catch (error) {
                // Error inesperado, enviar a Dead Letter Queue (DLQ) [cite: 26, 28]
                console.error('ORCHESTRATOR: Error processing message', error);
                await producer.send({
                    topic: 'txn.dlq',
                    messages: [{
                        key: message.key,
                        value: JSON.stringify({ error: error.message, originalMessage: message.value.toString() })
                    }],
                });
            }
        },
    });
};

run().catch(console.error);