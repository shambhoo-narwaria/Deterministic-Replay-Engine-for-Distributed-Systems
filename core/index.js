// =============================================================================
// CORE MODULE — Public API
// =============================================================================
// This is the entry point for the @replay-engine/core package.
// All shared utilities are exported from here for use by microservices.
//
// USAGE:
//   const { createEvent, EventTypes, createProducer, correlationMiddleware } = require('@replay-engine/core');
// =============================================================================

const { createEvent, validateEvent, EventTypes, EVENT_SCHEMA_VERSION } = require('./event-schema');
const { createProducer } = require('./kafka-producer');
const { createConsumer } = require('./kafka-consumer');
const { correlationMiddleware, generateCorrelationId } = require('./correlation-middleware');
const { createLogger } = require('./logger');

module.exports = {
    // Event Schema
    createEvent,
    validateEvent,
    EventTypes,
    EVENT_SCHEMA_VERSION,

    // Kafka Utilities
    createProducer,
    createConsumer,

    // Middleware
    correlationMiddleware,
    generateCorrelationId,

    // Logging
    createLogger,
};
