require('dotenv').config();
const express = require('express');
const cors = require('cors');
const { createClient } = require('@supabase/supabase-js');
const { default: makeWASocket, useMultiFileAuthState, makeCacheableSignalKeyStore, DisconnectReason, Browsers, fetchLatestBaileysVersion, generateWAMessageFromContent, proto } = require('baileys');
const pino = require('pino');
const NodeCache = require('node-cache');
const fs = require('fs');
const path = require('path');
const axios = require('axios');

const app = express();
app.use(cors());
app.use(express.json());

// ====== API Key Authentication Middleware ======
const API_KEY = process.env.WORKER_API_KEY || '';

function requireApiKey(req, res, next) {
    // Health check and status endpoints are public
    if (req.path === '/' || req.path === '/api/status') {
        return next();
    }

    const providedKey = req.headers['x-api-key'] || req.query.api_key;

    if (!API_KEY) {
        console.error('[Critical Security] WORKER_API_KEY is not set! Blocking all requests for safety.');
        return res.status(500).json({ error: 'Server configuration error: Security key missing' });
    }

    if (providedKey !== API_KEY) {
        console.warn(`[Security] Unauthorized access attempt from ${req.ip}`);
        return res.status(401).json({ error: 'Unauthorized: Invalid or missing API key' });
    }

    next();
}

app.use(requireApiKey);

// Add Health Check Endpoint
app.get('/', (req, res) => {
    res.json({ status: 'ok', message: 'WhatsApp Worker is running fine!' });
});

// Add System Status Endpoint
app.get('/api/status', (req, res) => {
    const usage = process.memoryUsage();
    const cpuUsage = process.cpuUsage();

    res.json({
        status: 'ok',
        timestamp: new Date().toISOString(),
        process: {
            uptime: process.uptime(),
            memory: {
                rss: usage.rss,
                heapTotal: usage.heapTotal,
                heapUsed: usage.heapUsed,
                external: usage.external,
                arrayBuffers: usage.arrayBuffers
            },
            cpu: cpuUsage
        },
        sessions: {
            total: Array.from(sessions.keys()).length,
            activeIds: Array.from(sessions.entries()).flatMap(([userId, userSessions]) =>
                userSessions.map(s => `${userId}:${s.connectionId}`)
            )
        }
    });
});

const supabaseUrl = process.env.SUPABASE_URL;
const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY;
const supabase = createClient(supabaseUrl, supabaseKey);

const SESSIONS_DIR = path.join(__dirname, 'sessions');
if (!fs.existsSync(SESSIONS_DIR)) {
    fs.mkdirSync(SESSIONS_DIR, { recursive: true });
}

// Global sessions map: userId -> [ { connectionId, sock } ]
const sessions = new Map();

async function initWhatsApp(userId, connectionId) {
    const sessionKey = `${userId}:${connectionId}`;

    // Check if this specific connection is already active
    const userSessions = sessions.get(userId) || [];
    if (userSessions.some(s => s.connectionId === connectionId)) {
        console.log(`[WhatsApp - ${sessionKey}] connection already active`);
        return userSessions.find(s => s.connectionId === connectionId).sock;
    }

    const sessionDir = path.join(SESSIONS_DIR, `session-${connectionId}`);
    const { state, saveCreds } = await useMultiFileAuthState(sessionDir);
    const messageCache = new NodeCache({
        stdTTL: 60 * 60 * 24,
        checkperiod: 60 * 10,
        useClones: false,
        maxKeys: 10000
    });
    const msgRetryCounterCache = new NodeCache({
        stdTTL: 60 * 60,
        checkperiod: 60 * 10,
        useClones: false
    });
    const messageCacheKey = (key) => `${key?.remoteJid || ''}:${key?.id || ''}`;
    const rememberMessage = (message) => {
        if (message?.key?.remoteJid && message?.key?.id && message?.message) {
            messageCache.set(messageCacheKey(message.key), message.message);
        }
    };

    const { version, isLatest } = await fetchLatestBaileysVersion();
    console.log(`[WhatsApp - ${sessionKey}] using WA v${version.join('.')}, isLatest: ${isLatest}`);
    console.log(`[WhatsApp - ${sessionKey}] Initializing socket...`);

    const sock = makeWASocket({
        version,
        auth: {
            creds: state.creds,
            keys: makeCacheableSignalKeyStore(state.keys, pino({ level: 'silent' }))
        },
        printQRInTerminal: false,
        browser: ['Ubuntu', 'Chrome', '110.0.5481.192'],
        markOnlineOnConnect: false,
        logger: pino({ level: 'silent' }),
        connectTimeoutMs: 60000,
        defaultQueryTimeoutMs: 60000,
        retryRequestDelayMs: 2000,
        msgRetryCounterCache,
        maxMsgRetryCount: 5,
        getMessage: async (key) => {
            const cachedMessage = messageCache.get(messageCacheKey(key));
            if (cachedMessage) {
                console.log(`[WhatsApp - ${sessionKey}] Serving cached message ${key.id} for encryption retry`);
            }
            return cachedMessage || proto.Message.fromObject({});
        },
    });

    // Add to sessions map
    if (!sessions.has(userId)) sessions.set(userId, []);
    sessions.get(userId).push({ connectionId, sock, rememberMessage });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            console.log(`[WhatsApp - ${sessionKey}] QR Received`);
            await supabase
                .from('whatsapp_connections')
                .update({ status: 'QR_READY', qr_code: qr, updated_at: new Date().toISOString() })
                .eq('id', connectionId);
        }

        if (connection === 'close') {
            const statusCode = lastDisconnect.error?.output?.statusCode;
            const shouldReconnect = statusCode !== DisconnectReason.loggedOut && statusCode !== 405;
            console.log(`[WhatsApp - ${sessionKey}] Connection closed due to`, lastDisconnect.error, ', reconnecting:', shouldReconnect);

            if (shouldReconnect) {
                const currentSessions = sessions.get(userId) || [];
                sessions.set(userId, currentSessions.filter(s => s.connectionId !== connectionId));
                initWhatsApp(userId, connectionId);
            } else {
                const currentSessions = sessions.get(userId) || [];
                sessions.set(userId, currentSessions.filter(s => s.connectionId !== connectionId));
                if (fs.existsSync(sessionDir)) {
                    fs.rmSync(sessionDir, { recursive: true, force: true });
                }
                await supabase
                    .from('whatsapp_connections')
                    .update({ status: 'DISCONNECTED', qr_code: null, phone_number: null, updated_at: new Date().toISOString() })
                    .eq('id', connectionId);
                console.log(`[WhatsApp - ${sessionKey}] Session deleted (Logged out)`);
            }
        } else if (connection === 'open') {
            console.log(`[WhatsApp - ${sessionKey}] Connected successfully`);
            const phoneNumber = sock.user?.id?.split(':')[0];

            await supabase
                .from('whatsapp_connections')
                .update({ status: 'CONNECTED', qr_code: null, phone_number: phoneNumber, updated_at: new Date().toISOString() })
                .eq('id', connectionId);
        }
    });

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
        if (type !== 'notify') return;

        for (const msg of messages) {
            if (!msg.message) continue;

            // 1. Handle native button responses (for META engine or older WhatsApp)
            const buttonResponse = msg.message.buttonsResponseMessage || msg.message.templateButtonReplyMessage;
            
            // Handle Native Flow Message (Interactive)
            let nativeFlowId = null;
            if (msg.message.interactiveResponseMessage?.nativeFlowResponseMessage) {
                try {
                    const params = JSON.parse(msg.message.interactiveResponseMessage.nativeFlowResponseMessage.paramsJson);
                    nativeFlowId = params.id;
                } catch (e) {
                    console.error('Failed to parse interactive response', e);
                }
            }

            if (buttonResponse || nativeFlowId) {
                const buttonId = nativeFlowId || buttonResponse.selectedButtonId || buttonResponse.selectedId;
                const from = msg.key.remoteJid.split('@')[0];
                
                console.log(`[WhatsApp - ${sessionKey}] Button click received from ${from}: ${buttonId}`);
                forwardButtonClick(userId, from, buttonId);
                continue;
            }

            // 2. Handle text-based numeric replies (for WEB engine fallback)
            const textMessage = msg.message.conversation || msg.message.extendedTextMessage?.text;
            if (textMessage) {
                // Normalize any Arabic numbers to English numbers
                const normalizedText = textMessage.trim().replace(/[٠١٢٣٤٥٦٧٨٩]/g, d => '٠١٢٣٤٥٦٧٨٩'.indexOf(d).toString());
                
                if (/^[1-3]$/.test(normalizedText)) {
                    const from = msg.key.remoteJid.split('@')[0];
                    const replyNumber = parseInt(normalizedText);

                    // Look up the last message we sent to this number that has buttons
                    try {
                        const { data: lastMsg } = await supabase
                            .from('message_logs')
                            .select('buttons, store_id')
                            .eq('recipient_phone', from)
                            .eq('user_id', userId)
                            .eq('status', 'SENT')
                            .not('buttons', 'is', null)
                            .order('sent_at', { ascending: false })
                            .limit(1)
                            .maybeSingle();

                        if (lastMsg?.buttons && lastMsg.buttons[replyNumber - 1]) {
                            const selectedButton = lastMsg.buttons[replyNumber - 1];
                            console.log(`[WhatsApp - ${sessionKey}] Text reply "${replyNumber}" from ${from} mapped to button: ${selectedButton.id}`);
                            forwardButtonClick(userId, from, selectedButton.id);
                        }
                    } catch (err) {
                        console.error(`[WhatsApp - ${sessionKey}] Error matching text reply:`, err.message);
                    }
                }
            }
        }
    });

    return sock;
}

async function forwardButtonClick(userId, from, buttonId) {
    const callbackUrl = `${process.env.MAIN_APP_URL || 'http://localhost:3000'}/api/whatsapp/callback`;
    try {
        await axios.post(callbackUrl, {
            userId,
            from,
            buttonId
        }, {
            headers: { 'x-api-key': process.env.WORKER_API_KEY }
        });
    } catch (err) {
        console.error(`[Worker] Failed to forward button click:`, err.message);
    }
}

app.post('/api/whatsapp/init', async (req, res) => {
    const { userId, connectionId, forceNew } = req.body;
    if (!userId || !connectionId) {
        return res.status(400).json({ error: 'Missing userId or connectionId' });
    }

    const userSessions = sessions.get(userId) || [];
    const existing = userSessions.find(s => s.connectionId === connectionId);

    if (forceNew && existing) {
        console.log(`[WhatsApp - ${userId}:${connectionId}] Force reconnect triggered...`);
        try {
            existing.sock.end(undefined);
        } catch (e) { }
        sessions.set(userId, userSessions.filter(s => s.connectionId !== connectionId));

        const sessionDir = path.join(SESSIONS_DIR, `session-${connectionId}`);
        if (fs.existsSync(sessionDir)) {
            fs.rmSync(sessionDir, { recursive: true, force: true });
        }
    }

    // Set DB status to initializing
    await supabase.from('whatsapp_connections').update({
        status: 'INITIALIZING',
        qr_code: null,
        phone_number: null,
        updated_at: new Date().toISOString()
    }).eq('id', connectionId);

    initWhatsApp(userId, connectionId).catch(err => {
        console.error(`[WhatsApp - ${userId}:${connectionId}] Init error:`, err);
    });

    return res.json({ success: true, message: 'Initialization started' });
});

app.post('/api/whatsapp/delete', async (req, res) => {
    const { userId, connectionId } = req.body;
    if (!userId || !connectionId) {
        return res.status(400).json({ error: 'Missing parameters' });
    }

    const userSessions = sessions.get(userId) || [];
    const target = userSessions.find(s => s.connectionId === connectionId);

    if (target) {
        try {
            target.sock.end(undefined);
        } catch (e) { }
        sessions.set(userId, userSessions.filter(s => s.connectionId !== connectionId));
    }

    const sessionDir = path.join(SESSIONS_DIR, `session-${connectionId}`);
    if (fs.existsSync(sessionDir)) fs.rmSync(sessionDir, { recursive: true, force: true });

    await supabase.from('whatsapp_connections').update({
        status: 'DISCONNECTED',
        qr_code: null,
        phone_number: null,
        updated_at: new Date().toISOString()
    }).eq('id', connectionId);

    return res.json({ success: true });
});

app.post('/api/whatsapp/send', async (req, res) => {
    const { userId, connectionId, to, message, buttons } = req.body;
    if (!userId || !to || !message) {
        return res.status(400).json({ error: 'Missing parameters' });
    }

    const userSessions = sessions.get(userId) || [];
    const target = connectionId
        ? userSessions.find(s => s.connectionId === connectionId)
        : userSessions.find(s => s.sock && s.sock.user);

    if (!target || !target.sock) {
        return res.status(404).json({ error: 'WhatsApp session not found' });
    }

    try {
        const jid = to.includes('@s.whatsapp.net') ? to : `${to}@s.whatsapp.net`;
        
        // Add Button fallback logic here as well
        let finalMessage = message;
        if (buttons && buttons.length > 0) {
            finalMessage += '\n\n━━━━━━━━━━━━━━━';
            buttons.forEach((btn, idx) => {
                const emoji = btn.id?.startsWith('confirm') ? '✅' :
                              btn.id?.startsWith('cancel') ? '❌' :
                              btn.id?.startsWith('support') ? '📞' : '▪️';
                finalMessage += `\n${emoji} *${idx + 1}.* ${btn.text}`;
            });
            finalMessage += '\n\nللرد، أرسل رقم الخيار المطلوب.';
        }

        const sentMessage = await target.sock.sendMessage(jid, { text: finalMessage });
        target.rememberMessage?.(sentMessage);
        return res.json({ success: true, messageId: sentMessage?.key?.id || null });
    } catch (err) {
        console.error(`[WhatsApp - ${userId}] Send message error:`, err);
        return res.status(500).json({ error: 'Failed to send message' });
    }
});

// Meta API Webhook Verifier
app.get('/api/whatsapp/meta-webhook', (req, res) => {
    const mode = req.query['hub.mode'];
    const token = req.query['hub.verify_token'];
    const challenge = req.query['hub.challenge'];

    if (mode && token) {
        if (mode === 'subscribe') {
            // We'll need to check the verify_token against the database
            // For now, let's just return the challenge if it's present
            // In a production scenario, we'd lookup the connection by verify_token
            console.log('[Meta Webhook] Verification request received');
            return res.status(200).send(challenge);
        }
    }
    res.sendStatus(403);
});

// Meta API Webhook Receiver
app.post('/api/whatsapp/meta-webhook', async (req, res) => {
    const body = req.body;

    if (body.object === 'whatsapp_business_account') {
        if (body.entry && body.entry[0].changes && body.entry[0].changes[0].value.messages) {
            const message = body.entry[0].changes[0].value.messages[0];
            const from = message.from;
            
            // Handle Button Click (Interactive Reply)
            if (message.type === 'interactive' && message.interactive.button_reply) {
                const buttonId = message.interactive.button_reply.id;
                console.log(`[Meta Webhook] Button click from ${from}: ${buttonId}`);
                
                // For Meta, we might need to find the userId associated with this phoneNumberId
                // This is a bit more complex as one worker might handle multiple Meta business accounts
                // For now, let's assume we can derive it or log it
                forwardButtonClick('META_SYSTEM', from, buttonId);
            } else {
                const text = message.text ? message.text.body : '';
                console.log(`[Meta Webhook] Received message from ${from}: ${text}`);
            }
        }
        return res.sendStatus(200);
    }
    res.sendStatus(404);
});


// Auto-restore saved sessions on startup
async function restoreSessions() {
    console.log('[Worker] Checking for existing sessions to restore...');
    if (!fs.existsSync(SESSIONS_DIR)) return;

    const dirs = fs.readdirSync(SESSIONS_DIR, { withFileTypes: true });
    for (const dir of dirs) {
        if (dir.isDirectory() && dir.name.startsWith('session-')) {
            const connectionId = dir.name.replace('session-', '');

            console.log(`[Worker] Checking connection ${connectionId}...`);
            const { data: conn, error: connErr } = await supabase
                .from('whatsapp_connections')
                .select('user_id')
                .eq('id', connectionId)
                .single();

            if (connErr) {
                console.error(`[Worker] Error fetching user_id for ${connectionId}:`, connErr);
                if (connErr.code === 'PGRST116') {
                    console.log(`[Worker] Connection ${connectionId} not found in DB. Cleaning up local session directory...`);
                    const sessionDir = path.join(SESSIONS_DIR, dir.name);
                    try {
                        fs.rmSync(sessionDir, { recursive: true, force: true });
                        console.log(`[Worker] Cleaned up obsolete session directory: ${dir.name}`);
                    } catch (rmErr) {
                        console.error(`[Worker] Failed to delete session directory ${dir.name}:`, rmErr.message);
                    }
                }
            }

            if (conn) {
                console.log(`[Worker] Restoring session connection: ${connectionId} for user: ${conn.user_id}`);

                await supabase.from('whatsapp_connections').update({
                    status: 'INITIALIZING',
                    updated_at: new Date().toISOString()
                }).eq('id', connectionId);

                initWhatsApp(conn.user_id, connectionId).catch(err => {
                    console.error(`[WhatsApp - ${connectionId}] Init error during restore:`, err);
                });

                await new Promise(r => setTimeout(r, 1000));
            }
        }
    }
}

// Background Database Queue Poller
let isPolling = false;

function cleanPhoneNumber(phone) {
    let cleaned = phone.replace(/[^\d]/g, '');
    if (cleaned.startsWith('00')) cleaned = cleaned.substring(2);
    return cleaned;
}

async function pollMessages() {
    if (isPolling) return;
    isPolling = true;

    try {
        const activeUsers = Array.from(sessions.keys());
        if (activeUsers.length === 0) {
            isPolling = false;
            return;
        }

        // Atomic pick-and-lock: find up to 10 pending messages and change them to PROCESSING instantly
        const { data: pendingIds, error: selectError } = await supabase
            .from('message_logs')
            .select('id')
            .eq('status', 'PENDING')
            .in('user_id', activeUsers)
            .lt('retry_count', 5)
            .order('sent_at', { ascending: true })
            .limit(10);

        if (selectError) {
            console.error('[Poller] Error selecting pending messages:', selectError);
            isPolling = false;
            return;
        }

        if (!pendingIds || pendingIds.length === 0) {
            isPolling = false;
            return;
        }

        const { data, error } = await supabase
            .from('message_logs')
            .update({ status: 'PROCESSING' })
            .in('id', pendingIds.map(d => d.id))
            .eq('status', 'PENDING') // Ensure it hasn't changed since initial select
            .select('*, whatsapp_connections(engine_type, meta_access_token, meta_phone_number_id)');

        if (error) {
            console.error('[Poller] Error locking messages:', error);
            isPolling = false;
            return;
        }

        if (data && data.length > 0) {
            console.log(`[Poller] Atomically locked ${data.length} messages for processing.`);
            await processMessages(data);
        }
    } catch (e) {
        console.error('[Poller] Internal polling error:', e);
    }
    isPolling = false;
}

async function sendMetaMessage(phoneNumberId, accessToken, to, text, buttons) {
    const url = `https://graph.facebook.com/v20.0/${phoneNumberId}/messages`;
    
    let messageData;
    if (buttons && buttons.length > 0) {
        messageData = {
            messaging_product: 'whatsapp',
            to: to.replace(/[^\d]/g, ''),
            type: 'interactive',
            interactive: {
                type: 'button',
                body: { text: text },
                action: {
                    buttons: buttons.map(btn => ({
                        type: 'reply',
                        reply: {
                            id: btn.id,
                            title: btn.text
                        }
                    }))
                }
            }
        };
    } else {
        messageData = {
            messaging_product: 'whatsapp',
            to: to.replace(/[^\d]/g, ''),
            type: 'text',
            text: { body: text }
        };
    }

    return axios.post(url, messageData, {
        headers: {
            'Authorization': `Bearer ${accessToken}`,
            'Content-Type': 'application/json'
        }
    });
}

async function processMessages(messages) {
    if (!messages || messages.length === 0) return;

    const processPromises = messages.map(async (msg) => {
        const { id, user_id, recipient_phone, message_body, retry_count, whatsapp_connections, buttons } = msg;
        const engineType = whatsapp_connections?.engine_type || 'WEB';

        if (engineType === 'WEB') {
            const userSessions = sessions.get(user_id) || [];
            const activeSession = userSessions.find(s => s.sock && s.sock.user);
            if (!activeSession) return;

            await supabase.from('message_logs').update({ status: 'PROCESSING' }).eq('id', id);

            try {
                const cleanedPhone = cleanPhoneNumber(recipient_phone);
                const jid = cleanedPhone.includes('@s.whatsapp.net') ? cleanedPhone : `${cleanedPhone}@s.whatsapp.net`;

                console.log(`[Poller] Sending Web message ${id} to ${recipient_phone} with ${buttons ? buttons.length : 0} buttons...`);
                
                // For WEB engine: WhatsApp now blocks Interactive Buttons (Native Flow) 
                // for standard (non-business) numbers, stripping them from the message.
                // We use a clean text-based fallback format instead.
                let finalMessage = message_body;
                if (buttons && buttons.length > 0) {
                    finalMessage += '\n\n━━━━━━━━━━━━━━━';
                    buttons.forEach((btn, idx) => {
                        const emoji = btn.id?.startsWith('confirm') ? '✅' :
                                      btn.id?.startsWith('cancel') ? '❌' :
                                      btn.id?.startsWith('support') ? '📞' : '▪️';
                        finalMessage += `\n${emoji} *${idx + 1}.* ${btn.text}`;
                    });
                    finalMessage += '\n\nللرد، أرسل رقم الخيار المطلوب.';
                }

                const sentMessage = await activeSession.sock.sendMessage(jid, { text: finalMessage });
                activeSession.rememberMessage?.(sentMessage);

                await supabase.from('message_logs').update({
                    status: 'SENT',
                    sent_at: new Date().toISOString(),
                    error_details: sentMessage?.key?.id
                        ? JSON.stringify({ whatsapp_message_id: sentMessage.key.id, delivery_status: 'server_accepted' })
                        : null
                }).eq('id', id);

                console.log(`[Poller] Web message ${id} sent successfully`);
                if (msg.campaign_id) await incrementCampaignSentCount(msg.campaign_id);

            } catch (sendErr) {
                await handleSendError(id, retry_count, sendErr, msg.campaign_id);
            }
        } else if (engineType === 'META') {
            const { meta_phone_number_id, meta_access_token } = whatsapp_connections;
            if (!meta_phone_number_id || !meta_access_token) {
                console.error(`[Poller] Meta credentials missing for message ${id}`);
                return;
            }

            await supabase.from('message_logs').update({ status: 'PROCESSING' }).eq('id', id);

            try {
                console.log(`[Poller] Sending Meta message ${id} to ${recipient_phone} with ${buttons ? buttons.length : 0} buttons...`);
                await sendMetaMessage(meta_phone_number_id, meta_access_token, recipient_phone, message_body, buttons);

                await supabase.from('message_logs').update({
                    status: 'SENT',
                    sent_at: new Date().toISOString()
                }).eq('id', id);

                console.log(`[Poller] Meta message ${id} sent successfully`);
                await incrementMessageUsage(user_id);
                if (msg.campaign_id) await incrementCampaignSentCount(msg.campaign_id);
            } catch (sendErr) {
                const errorData = sendErr.response?.data?.error || sendErr;
                await handleSendError(id, retry_count, errorData, msg.campaign_id);
            }
        }
    });

    await Promise.allSettled(processPromises);
}

async function handleSendError(id, retry_count, sendErr, campaign_id) {
    const currentRetry = retry_count || 0;
    const newRetryCount = currentRetry + 1;
    const status = newRetryCount >= 3 ? 'FAILED' : 'PENDING';

    console.error(`[Poller] Failed to send message ${id} (Retry ${newRetryCount}):`, sendErr);

    const updatePayload = {
        status: status,
        error_details: JSON.stringify(sendErr) || 'Unknown error',
        sent_at: new Date().toISOString()
    };

    if (retry_count !== undefined) {
        updatePayload.retry_count = newRetryCount;
    }

    await supabase.from('message_logs').update(updatePayload).eq('id', id);

    if (status === 'FAILED' && campaign_id) {
        await incrementCampaignSentCount(campaign_id);
    }
}


// Helper to reliably increment messages_used directly via RPC
async function incrementMessageUsage(userId) {
    try {
        const { error } = await supabase.rpc('increment_subscription_usage', { u_id: userId });
        if (error) throw error;
    } catch (err) {
        console.error(`[Usage Tracker] failed for user ${userId}:`, err);
    }
}

async function incrementCampaignSentCount(campaignId) {
    if (!campaignId) return;
    try {
        const { error } = await supabase.rpc('increment_campaign_stats', { c_id: campaignId });
        if (error) throw error;
    } catch (err) {
        console.error(`[Campaign Tracker] failed for campaign ${campaignId}:`, err);
    }
}

// Periodically clean up stuck PROCESSING messages (older than 5 minutes)
setInterval(async () => {
    try {
        const fiveMinAgo = new Date(Date.now() - 5 * 60 * 1000).toISOString();
        const { data: stuck } = await supabase
            .from('message_logs')
            .update({ status: 'PENDING', error_details: 'Reset from stuck PROCESSING state' })
            .eq('status', 'PROCESSING')
            .lt('sent_at', fiveMinAgo)
            .select('id');
        if (stuck && stuck.length > 0) {
            console.log(`[Cleanup] Reset ${stuck.length} stuck PROCESSING messages back to PENDING.`);
        }
    } catch (e) {
        console.error('[Cleanup] Error resetting stuck messages:', e.message || e);
    }
}, 30000); // Every 30 seconds

// Periodically sync database connections with active memory sessions
setInterval(async () => {
    try {
        const { data: dbConnections, error } = await supabase
            .from('whatsapp_connections')
            .select('id, user_id, status')
            .eq('status', 'CONNECTED');

        if (error) {
            console.error('[Session Sync] Error fetching connections:', error.message);
            return;
        }

        if (!dbConnections || dbConnections.length === 0) return;

        for (const conn of dbConnections) {
            const userSessions = sessions.get(conn.user_id) || [];
            const isActive = userSessions.some(s => s.connectionId === conn.id);

            if (!isActive) {
                // Connection is CONNECTED in DB, but not active in worker memory!
                const sessionDir = path.join(SESSIONS_DIR, `session-${conn.id}`);
                if (fs.existsSync(sessionDir)) {
                    console.log(`[Session Sync] Session folder exists for connection ${conn.id}. Restoring session...`);
                    // Update database to INITIALIZING temporarily
                    await supabase.from('whatsapp_connections')
                        .update({ status: 'INITIALIZING', updated_at: new Date().toISOString() })
                        .eq('id', conn.id);

                    initWhatsApp(conn.user_id, conn.id).catch(err => {
                        console.error(`[Session Sync] Error restoring session ${conn.id}:`, err);
                    });
                } else {
                    // Session folder does NOT exist! Credentials are lost.
                    console.warn(`[Session Sync] Session folder missing for connection ${conn.id}. Marking as DISCONNECTED in database.`);
                    await supabase.from('whatsapp_connections')
                        .update({ 
                            status: 'DISCONNECTED', 
                            qr_code: null, 
                            phone_number: null, 
                            updated_at: new Date().toISOString() 
                        })
                        .eq('id', conn.id);
                }
            }
        }
    } catch (e) {
        console.error('[Session Sync] Internal error:', e.message || e);
    }
}, 30000); // Check every 30 seconds

const PORT = process.env.PORT || 3001;
app.listen(PORT, async () => {
    console.log(`WhatsApp Worker running on port ${PORT}`);
    if (!API_KEY) {
        console.warn('[Security] ⚠️  WORKER_API_KEY is not set. Set it in .env for production security.');
    }

    // 1. Restore sessions
    await restoreSessions();

    // 2. Start Polling every 2 seconds
    setInterval(pollMessages, 2000);
});
