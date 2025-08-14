const { logger } = require('../components/logger');
const smpp = require('smpp');

function lookupPDUStatusKey(pduCommandStatus) {
    for (var k in smpp.errors) {
        if (smpp.errors[k] == pduCommandStatus) {
            return k
        }
    }
}

module.exports = async (session, job, done) => {
    // return;
    try {

        console.log(session);
        console.log('job', job);
        console.log('done', done);
        // console.log('Session Connected in Queue',isConnected);
        // logger.log('info', "[SMS] SMS Request Received Consumer", { tags: 'sms_received_consumer', data: { job: job } });

        if (job.data.type == 'multi') {
            var number = job.data.participant_phone;
            var name = job.data.participant_full_name;
            var message = job.data.message.replace("{name}", name);
        } else {
            var number = job.data.msisdn;
            var message = job.data.message;
        }

        console.log('number', number);
        console.log('message', message);
        session.submit_sm({
            // source_addr:'Airtel',
            source_addr: 'AirtelQuiz',
            service_type: '',
            source_addr_ton: 5,
            source_addr_npi: 0,
            dest_addr_ton: 1,
            dest_addr_npi: 1,
            destination_addr: number,
            short_message: message
        }, async function (pdu) {
            if (typeof pdu === 'object' && pdu !== null) {
                if (pdu.command_status == 0) {
                    // Message successfully sent
                    logger.log('info', "[SMS] SMS Successfully Send", { tags: 'sms_send', data: { message_id: pdu.message_id, status: true, msisdn: number } });
                    const result = await Promise.resolve({ status: true, message: 'Messages Send', data: job })
                    done(null, { result })
                } else {
                    const result = await Promise.resolve({ status: false, message: 'Messages Send', data: job })
                    logger.log('alert', "[SMS] SMS Failed", { tags: 'sms_send', data: { message_id: pdu.message_id, status: false, msisdn: number, command_status: pdu.command_status, command_message: lookupPDUStatusKey(pdu.command_status) } });
                    // done(null)
                    done(new Error(JSON.stringify(pdu)));
                }
            }
        });
    } catch (e) {
        console.error(e)
    }
}
