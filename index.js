const { Kafka, logLevel } = require('kafkajs')

const BROKERS = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',')

// See docs/kafka-topics-quote-transfer.md at the repo root for how these
// topics were identified (producer/consumer mapping, payload shapes).
const TOPICS = [
  'topic-quotes-post',
  'topic-quotes-put',
  'topic-transfer-prepare',
  'topic-transfer-fulfil',
  'topic-notification-event'
]

const GROUP_ID = process.env.KAFKA_GROUP_ID || 'kafka-topic-listener-prototype'

const kafka = new Kafka({
  clientId: 'kafka-topic-listener',
  brokers: BROKERS,
  logLevel: logLevel.WARN,
  retry: {
    initialRetryTime: 1000,
    retries: Infinity,
    maxRetryTime: 10000
  }
})

const consumer = kafka.consumer({ groupId: GROUP_ID })

function decodePayload (topic, rawValue) {
  let parsed
  try {
    parsed = JSON.parse(rawValue.toString())
  } catch (err) {
    return { decodeError: `Failed to parse message value as JSON: ${err.message}` }
  }

  const contentPayload = parsed?.content?.payload

  // Transfer topics carry a base64 "data:...;base64,<payload>" URI string.
  // Quote topics carry the FSPIOP payload as a plain JSON object already.
  if (typeof contentPayload === 'string' && contentPayload.includes('base64,')) {
    try {
      const base64Part = contentPayload.split('base64,')[1]
      const decoded = Buffer.from(base64Part, 'base64').toString('utf8')
      parsed.content.payloadDecoded = JSON.parse(decoded)
    } catch (err) {
      parsed.content.payloadDecodeError = `Failed to decode base64 payload: ${err.message}`
    }
  }

  return parsed
}

async function run () {
  await consumer.connect()
  console.log(`Connected to Kafka brokers: ${BROKERS.join(', ')}`)

  for (const topic of TOPICS) {
    await consumer.subscribe({ topic, fromBeginning: false })
    console.log(`Subscribed to: ${topic}`)
  }

  console.log(`Consumer group: ${GROUP_ID}`)
  console.log('Waiting for messages... (Ctrl+C to stop)\n')

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const decoded = decodePayload(topic, message.value)

      console.log('='.repeat(80))
      console.log(`[${topic}] partition=${partition} offset=${message.offset} key=${message.key?.toString() ?? null}`)
      console.log(JSON.stringify(decoded, null, 2))
      console.log('')
    }
  })
}

run().catch((err) => {
  console.error('Fatal error in kafka-topic-listener:', err)
  process.exit(1)
})

process.on('SIGINT', async () => {
  console.log('\nShutting down...')
  await consumer.disconnect()
  process.exit(0)
})
