const express = require('express');
const iconv = require('iconv-lite');
require('dotenv').config()
const bodyParser = require('body-parser');
const chunk = require('underscore/cjs/chunk.js');
const CloudWatchTransport = require('winston-aws-cloudwatch');
const router = express.Router();
const app = express();
const port = 3005;
const smpp = require('smpp');
console.log(process.env.NODE_ENV);
app.use(bodyParser.urlencoded({ extended: false }));
const Queue = require('bull')
const { createBullBoard } = require('@bull-board/api')
const { BullAdapter } = require('@bull-board/api/bullAdapter')
const { ExpressAdapter } = require('@bull-board/express');
const path = require('path');
// const {session} = require('./components/airtelsmpp');
const { logger } = require('./components/logger');
const { default: axios } = require('axios');


const procPath = (...args) => path.resolve(__dirname, 'processors', ...args)
var NODE_ENV = process.env.NODE_ENV || 'development';

const basePath = '/tracking';

const bulkSMS = new Queue('bulksms', { redis: { port: process.env.REDIS_PORT, host: process.env.REDIS_HOST, password: process.env.REDIS_PASS } });
const bultQuestion = new Queue('bulkQuestions', { redis: { port: process.env.REDIS_PORT, host: process.env.REDIS_HOST } });

const serverAdapter = new ExpressAdapter();
serverAdapter.setBasePath(basePath);


createBullBoard({
    queues: [
        new BullAdapter(bulkSMS),
        new BullAdapter(bultQuestion),
    ],
    serverAdapter
})

var config = {
    logGroupName: 'AirtelTrivia_dev',
    logStreamName: 'SMPP_DEV1',
    createLogGroup: true,
    createLogStream: true,
    awsConfig: {
        accessKeyId: process.env.CLOUDWATCH_ACCESS_KEY_ID,
        secretAccessKey: process.env.CLOUDWATCH_SECRET_ACCESS_KEY,
        region: process.env.CLOUDWATCH_REGION
    },
    formatLog: function (item) {
        return item.level + ': ' + item.message + ' ' + JSON.stringify(item.meta)
    }
};

// if (NODE_ENV != 'development') logger.add(new CloudWatchTransport(config));
// parse application/json
app.use(bodyParser.json());

function logRequest(req, res, next) {
    logger.info(req.url)
    next()
}
app.use(basePath, serverAdapter.getRouter());
app.use(logRequest);


function lookupPDUStatusKey(pduCommandStatus) {
    for (var k in smpp.errors) {
        if (smpp.errors[k] == pduCommandStatus) {
            return k
        }
    }
}

function truncateString(str, maxLength = 160) {
    if (str.length <= maxLength) {
        return str; // Return the string as is if it's already within the max length
    }
    return str.slice(0, maxLength); // Otherwise, truncate the string to the max length
}

function removeAccents(str) {
    // return str;
    str = String(str).replaceAll("�", "");
    return str.normalize("NFD") // Normalise le texte en forme décomposée (lettre + accent)
        .replace(/[\u0300-\u036f']/g, ''); // Supprime les caractères diacritiques (accents)
}

// Configuration SMPP
const smppConfig = {
    host: 'messaging.airtel.cd',  // Adresse du serveur SMPP
    port: 9001,               // Port du serveur SMPP
    system_id: 'AirtelQuiz',   // Identifiant système SMPP
    password: '@irtElq1',     // Mot de passe
    source_addr: 'AirtelQuiz',   // ID de l'expéditeur
  };

// Initialiser 10 sessions SMPP dans un pool
const smppSessions = [];
let sessionIndex = 0;

// Fonction pour reconnecter une session perdue
const reconnectSession = (session, index) => {
    setTimeout(() => {
      console.log(`Tentative de reconnexion de la session SMPP ${index + 1}`);
      session.connect();
    }, 5000); // Essayer de se reconnecter après 5 secondes
  };

// Créer un pool de 10 sessions SMPP
for (let i = 0; i < 10; i++) {
  const session = new smpp.Session({ host: 'messaging.airtel.cd', port: 9001, debug: true, auto_enquire_link_period: 10000, connectTimeout: 20000 });

  session.on('connect', () => {
    console.log(`Session SMPP ${i + 1} connectée`);
    session.bind_transceiver({
      system_id: smppConfig.system_id,
      password: smppConfig.password
    });
  });

  session.on('bind_transceiver', (pdu) => {
    if (pdu.command_status === 0) {
      console.log(`Session SMPP ${i + 1} liée avec succès`);
    }
  });

  session.on('close', () => {
    console.log(`Session SMPP ${i + 1} fermée`);
    // Réessayer de reconnecter la session
    reconnectSession(session, i);
  });

  session.on('error', (err) => {
    console.log(`Erreur sur la session SMPP ${i + 1}:`, err);
    // Réessayer de reconnecter la session
    reconnectSession(session, i);
  });

  smppSessions.push(session);
}

// Fonction pour obtenir une session disponible
const getAvailableSession = () => {
    let attempts = 0;
    while (attempts < smppSessions.length) {
      const session = smppSessions[sessionIndex];
      if (session.closed === false) {
        sessionIndex = (sessionIndex + 1) % smppSessions.length;  // Dispatcher au prochain
        return session;
      }
      attempts++;
      sessionIndex = (sessionIndex + 1) % smppSessions.length;  // Tenter la session suivante
    }
    return null;
  };

// Fonction pour envoyer un SMS via une session SMPP
const sendSMS = (session, number, message) => {
    return new Promise((resolve, reject) => {
      // const session = getAvailableSession();
      
      if (!session) {
        reject(new Error('Aucune session SMPP disponible'));
        return;
      }
  
      session.submit_sm({
        source_addr: 'AirtelQuiz',
        service_type: '',
        source_addr_ton: 5,
        source_addr_npi: 0,
        dest_addr_ton: 1,
        dest_addr_npi: 1,
        destination_addr: number,
        short_message: removeAccents(truncateString(`${message}`, 160)),
      }, (pdu) => {
        if (pdu.command_status === 0) {
          console.log(`Message envoyé à ${number}`);
          resolve(true);
        } else {
          console.log(`Échec de l'envoi à ${number}: ${pdu.command_status}`);
          reject(new Error(`Failed to send SMS to ${number}`));
        }
      });
    });
  };
  
// Processus Bull pour envoyer les SMS
bulkSMS.process(10, async (job, done) => {
    if (job.data.type == 'multi') {
        var number = job.data.participant_phone;
        var name = job.data.participant_full_name;
        var message = job.data.message.replace("{name}", name);
    } else {
        var number = job.data.msisdn;
        var message = job.data.message;
    }
    try {
      const session = getAvailableSession();
      // Utilisation de la session SMPP disponible pour l'envoi du SMS
      await sendSMS(session, number, message);
      console.log(`SMS envoyé à ${number}`);
      done()
    } catch (error) {
      console.error(`Erreur lors de l'envoi du SMS à ${number}:`, error.message);
      done({ message: error.message });
    }
});

bultQuestion.process(10, async (job, done)=>{
  try{
    const session = getAvailableSession(); 

    const delay = (ms) => new Promise(resolve => setTimeout(resolve, ms));

    for(let i = 0; i < job.data.messages.length ; i++){
      await sendSMS(session, job.data.number, job.data.messages[i]);
       // Pause de 3 secondes avant d'envoyer le prochain message
      await delay(10000); // 3000 ms = 3 secondes
    }
    done();
  }catch(error){
    console.log(error)
    done({ message: error.message });
  }
})

bulkSMS.on('completed', job => {
    console.log(`Job with id ${job.id} has been completed`);
    // Get the next available SMPP session (round-robin or other strategy)
    const smppSession = smppSessions[job.id % 5];
    shot()
})

app.listen(port, () => {
    logger.log('info', "[APP] APP Successfull Running", { tags: 'app_running' });
});

process.on('uncaughtException', err => {
    console.log(err);
    logger.log('alert', "[SMS] Server Not Responsping", { tags: 'server_not_responding', data: err });
    process.exit(1); // mandatory (as per the Node.js docs)
});

