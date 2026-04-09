package com.amarnetake.EmailNotificationMicroservice.consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

import com.amarnetake.EmailNotificationMicroservice.error.NotRetryableException;
import com.amarnetake.EmailNotificationMicroservice.error.RetryableException;
import com.amarnetake.core.ProductCreatedEvent;


// @KafkaListener can be placed either on:
// 1. Class level → then multiple methods can handle different payloads using @KafkaHandler
// 2. Method level → simplest and most commonly used approach 
//
// Here we are using CLASS level annotation.
//
// topics = "product-created-events-topic" → this consumer will subscribe to this Kafka topic
// groupId (if not provided here) is picked from application.properties
//
// IMPORTANT:
// - Consumers with same group-id share the load (each partition handled by one consumer)
// - Consumers with different group-id receive ALL messages independently (pub-sub behavior)
//
// Kafka DOES NOT delete messages after consumption.
// Messages are retained for configured retention period (default: 7 days)

@Component
//@KafkaListener(topics = "product-created-events-topic", groupId="product-created-events")
@KafkaListener(topics = "product-created-events-topic")
public class ProductCreatedEventHandler {

    private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());
    
    public RestTemplate restTemplate;
    
    
    @Autowired
    public ProductCreatedEventHandler(RestTemplate restTemplate) {
		super();
		this.restTemplate = restTemplate;
	}



	// @KafkaHandler is used when @KafkaListener is placed at CLASS level
    // Each method handles a specific type of message (based on payload type)
    //
    // Spring Kafka uses message type (from headers or config) to decide which method to call
    //
    // IMPORTANT:
    // - Method is automatically invoked when a message arrives
    // - No manual polling required
    // - Message is deserialized before reaching here (using configured deserializer)

    @KafkaHandler
 // This method is called whenever a new message of type ProductCreatedEvent is received
    public void handle(ProductCreatedEvent productCreatedEvent) {
    	
    	//if(true) throw new NotRetryableException("Some error occurred. Do not retry to consume message from topic and put it in DLT...");
        
        // OFFSET:
        // Kafka tracks offset per (consumer-group, topic, partition)
        // After successful processing, offset is committed automatically (by default)
        //
        // ORDER GUARANTEE:
        // - Order is guaranteed within a partition
        // - No guarantee across partitions
        //
        // ERROR HANDLING:
        // - If exception occurs, message can be retried depending on config
        // - Can be sent to Dead Letter Topic (DLT) in production setups
        //
        // BEST PRACTICE:
        // - Keep this method lightweight
        // - Delegate business logic to service layer

        LOGGER.info("Received a new event: {}", productCreatedEvent.getTitle());
        
//        String requestUrl = "http://localhost:6000/response/200";
//        try {
//        	ResponseEntity<String> response = restTemplate.exchange(requestUrl, HttpMethod.GET, null, String.class);
//        	if(response.getStatusCode().is2xxSuccessful()) {
//        		LOGGER.info("Received response from a remote service: " + response.getBody());
//        	}
//        }
//        catch(ResourceAccessException e) {  //If destination microservice is not available or down(not running)
//        	LOGGER.error(e.getMessage());
//        	throw new RetryableException(e); 
//        }
//        catch(HttpClientErrorException e) {
//        	LOGGER.error(e.getMessage());
//        	//Since it is a client error(Bad request,Forbidden,UnAuthorized,Not Found etc., 
//        	//retry won't likely fix it automatically
//        	throw new NotRetryableException(e);
//        }
//        catch(Exception e) {
//        	LOGGER.error(e.getMessage());
//        	throw new NotRetryableException(e);
//        }
        
    }
}