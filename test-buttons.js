const { default: makeWASocket, useMultiFileAuthState, DisconnectReason, Browsers, generateWAMessageFromContent, proto } = require('baileys');
const pino = require('pino');

async function testButtons() {
    const { state, saveCreds } = await useMultiFileAuthState('./auth_info');
    const sock = makeWASocket({
        auth: state,
        logger: pino({ level: 'silent' }),
        browser: Browsers.macOS('Desktop'),
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect } = update;
        if (connection === 'open') {
            console.log('Connected!');
            
            // Replace with your phone number to test
            const jid = sock.user.id.split(':')[0] + '@s.whatsapp.net';
            
            try {
                // Method 1: interactiveMessage (Native Flow)
                const formattedButtons = [
                    {
                        name: "quick_reply",
                        buttonParamsJson: JSON.stringify({
                            display_text: "تأكيد الطلب",
                            id: "confirm_test"
                        })
                    }
                ];

                const flowMsg = generateWAMessageFromContent(jid, {
                    viewOnceMessage: {
                        message: {
                            messageContextInfo: {
                                deviceListMetadata: {},
                                deviceListMetadataVersion: 2
                            },
                            interactiveMessage: proto.Message.InteractiveMessage.create({
                                body: proto.Message.InteractiveMessage.Body.create({
                                    text: "رسالة تجريبية للأزرار التفاعلية"
                                }),
                                footer: proto.Message.InteractiveMessage.Footer.create({
                                    text: "الرجاء الاختيار من الأزرار"
                                }),
                                header: proto.Message.InteractiveMessage.Header.create({
                                    title: "تجربة",
                                    subtitle: "تجربة",
                                    hasMediaAttachment: false
                                }),
                                nativeFlowMessage: proto.Message.InteractiveMessage.NativeFlowMessage.create({
                                    buttons: formattedButtons
                                })
                            })
                        }
                    }
                }, { userJid: sock.user.id });

                await sock.relayMessage(jid, flowMsg.message, { messageId: flowMsg.key.id });
                console.log('Test message sent via Native Flow');
                
            } catch (err) {
                console.error(err);
            }
            
            setTimeout(() => process.exit(0), 5000);
        }
    });
}
testButtons();
