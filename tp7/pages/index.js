// pages/index.js
import { useState, useEffect } from 'react';

// URL del Gateway WebSocket (definida en .env.local)
const WS_URL = process.env.NEXT_PUBLIC_WS_URL || 'ws://localhost:8080';

export default function HomePage() {
    // Estado para el formulario
    const [userId, setUserId] = useState('user-123'); // [cite: 83]
    const [fromAccount, setFromAccount] = useState('ACC-001'); // [cite: 91]
    const [toAccount, setToAccount] = useState('ACC-002'); // [cite: 87]
    const [amount, setAmount] = useState(100.50); // [cite: 92]
    const [currency, setCurrency] = useState('USD'); // [cite: 85]

    // Estado para la UI
    const [timelineEvents, setTimelineEvents] = useState([]); // [cite: 88]
    const [wsStatus, setWsStatus] = useState('Disconnected'); // [cite: 80]
    const [currentTransactionId, setCurrentTransactionId] = useState(null);

    // Efecto para manejar la conexión WebSocket
    useEffect(() => {
        const ws = new WebSocket(WS_URL);

        ws.onopen = () => {
            setWsStatus('Connected');
            // Al conectar, nos suscribimos al User ID del formulario
            // (El gateway.js espera este formato)
            if (userId) {
                ws.send(JSON.stringify({ type: 'subscribe', userId: userId }));
            }
        };

        ws.onclose = () => {
            setWsStatus('Disconnected');
        };

        ws.onerror = () => {
            setWsStatus('Error');
        };

        // Mensaje recibido desde el Gateway WS
        ws.onmessage = (event) => {
            const eventData = JSON.parse(event.data);
            console.log('WS Event Received:', eventData);

            // Mostrar solo eventos de la transacción actual
            // (Podrías quitar este filtro si quieres ver todos)
            if (eventData.transactionId === currentTransactionId) {
                setTimelineEvents((prevEvents) => [...prevEvents, eventData]);
            }
        };

        // Limpieza al desmontar el componente
        return () => {
            ws.close();
        };
    }, [userId, currentTransactionId]); // Reconectar si el userId o la txId cambian

    // Manejador del envío del formulario
    const handleSubmit = async (e) => {
        e.preventDefault();
        setTimelineEvents([]); // Limpiar timeline anterior [cite: 97]

        const transactionData = { fromAccount, toAccount, amount, currency, userId };

        try {
            // 1. Llamar a nuestra API de Next.js
            const response = await fetch('/api/transactions', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(transactionData),
            });

            if (!response.ok) {
                throw new Error('API request failed');
            }

            const data = await response.json();

            // 2. Guardar el ID de la transacción para filtrar eventos
            setCurrentTransactionId(data.transactionId);

            // 3. Iniciar el timeline con el primer evento "falso"
            setTimelineEvents([{ type: 'Transaction Initiated', ts: Date.now(), payload: transactionData }]);

        } catch (error) {
            console.error('Error initiating transaction', error);
            alert('Error: ' + error.message);
        }
    };

    // --- JSX (Estilos en línea para simplicidad, basados en el mockup) ---
    return (
        <div style={{ padding: '2rem', backgroundColor: '#111', color: 'white', minHeight: '100vh', fontFamily: 'Arial' }}>

            {/* Header */}
            <header style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '2rem' }}>
                <div>
                    <h1 style={{ margin: 0 }}>Banking Events System</h1> {/* [cite: 78] */}
                    <p style={{ margin: 0, color: '#888' }}>Real-time transaction processing with Kafka</p> {/* [cite: 79] */}
                </div>
                <div style={{ padding: '0.5rem 1rem', borderRadius: '8px', backgroundColor: wsStatus === 'Connected' ? 'green' : 'red' }}>
                    {wsStatus} {/* [cite: 80] */}
                </div>
            </header>

            {/* Main Content */}
            <main style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '2rem' }}>

                {/* Columna 1: Formulario */}
                <section style={{ backgroundColor: '#1a1a1a', padding: '1.5rem', borderRadius: '8px' }}>
                    <h2 style={{ borderBottom: '1px solid #333', paddingBottom: '0.5rem' }}>New Transaction</h2> {/* [cite: 81] */}
                    <form onSubmit={handleSubmit}>
                        {/* Form Fields */}
                        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '1rem', marginBottom: '1.5rem' }}>
                            <div><label>User ID</label><input type="text" value={userId} onChange={(e) => setUserId(e.target.value)} style={inputStyle} /></div> {/* [cite: 83] */}
                            <div><label>Currency</label><input type="text" value={currency} onChange={(e) => setCurrency(e.target.value)} style={inputStyle} /></div> {/* [cite: 85] */}
                            <div><label>From Account</label><input type="text" value={fromAccount} onChange={(e) => setFromAccount(e.target.value)} style={inputStyle} /></div> {/* [cite: 90] */}
                            <div><label>To Account</label><input type="text" value={toAccount} onChange={(e) => setToAccount(e.target.value)} style={inputStyle} /></div> {/* [cite: 86] */}
                            <div><label>Amount</label><input type="number" value={amount} onChange={(e) => setAmount(parseFloat(e.target.value))} style={inputStyle} /></div> {/* [cite: 92] */}
                        </div>
                        <button type="submit" style={buttonStyle}>Initiate Transaction</button> {/* [cite: 95] */}
                    </form>
                </section>

                {/* Columna 2: Timeline */}
                <section style={{ backgroundColor: '#1a1a1a', padding: '1.5rem', borderRadius: '8px' }}>
                    <h2 style={{ borderBottom: '1px solid #333', paddingBottom: '0.5rem' }}>Transaction Timeline</h2> {/* [cite: 88] */}
                    <div style={{ minHeight: '300px', paddingTop: '1rem' }}>
                        {timelineEvents.length === 0 ? (
                            <p style={{ textAlign: 'center', color: '#888' }}>No events yet. Create a transaction to see the timeline.</p> /* [cite: 98] */
                        ) : (
                            <ul style={{ listStyle: 'none', padding: 0 }}>
                                {timelineEvents.map((event, index) => (
                                    <li key={index} style={{ marginBottom: '0.5rem', padding: '0.5rem', backgroundColor: '#222', borderRadius: '4px' }}>
                                        <strong>{event.type}</strong>
                                        <span style={{ fontSize: '0.8rem', color: '#888', marginLeft: '1rem' }}>{new Date(event.ts).toLocaleTimeString()}</span>
                                        <pre style={{ fontSize: '0.75rem', color: '#aaa', margin: '0.25rem 0 0 0', overflow: 'auto' }}>
                                            {JSON.stringify(event.payload, null, 2)}
                                        </pre>
                                    </li>
                                ))}
                            </ul>
                        )}
                    </div>
                </section>
            </main>
        </div>
    );
}

// Estilos simples
const inputStyle = { width: '100%', padding: '0.5rem', backgroundColor: '#333', border: '1px solid #555', color: 'white', borderRadius: '4px', marginTop: '0.25rem' };
const buttonStyle = { width: '100%', padding: '0.75rem', backgroundColor: '#0070f3', color: 'white', border: 'none', borderRadius: '4px', fontSize: '1rem', cursor: 'pointer' };