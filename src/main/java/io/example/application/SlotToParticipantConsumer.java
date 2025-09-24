package io.example.application;

import akka.javasdk.annotations.ComponentId;
import akka.javasdk.annotations.Consume;
import akka.javasdk.client.ComponentClient;
import akka.javasdk.client.EventSourcedEntityClient;
import akka.javasdk.consumer.Consumer;
import io.example.domain.BookingEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// This class is responsible for consuming events from the booking
// slot entity and turning those into command calls on the
// participant slot entity
@ComponentId("booking-slot-consumer")
@Consume.FromEventSourcedEntity(BookingSlotEntity.class)
public class SlotToParticipantConsumer extends Consumer {

    private final ComponentClient client;
    private final Logger logger = LoggerFactory.getLogger(getClass());

    public SlotToParticipantConsumer(ComponentClient client) {
        this.client = client;
    }

    public Effect onEvent(BookingEvent event) {
        EventSourcedEntityClient entityClient = client.forEventSourcedEntity(participantSlotId(event));

        switch(event) {
            case BookingEvent.ParticipantBooked evt -> {
                logger.info("Booking {} for participant {}", evt.bookingId(), evt.participantId());
                entityClient
                    .method(ParticipantSlotEntity::book)
                    .invoke(new ParticipantSlotEntity.Commands.Book(evt.slotId(), evt.participantId(), evt.participantType(), evt.bookingId()));
            }
            case BookingEvent.ParticipantUnmarkedAvailable evt -> {
                logger.info("Participant {} unmarked available", evt.participantId());
                entityClient
                    .method(ParticipantSlotEntity::unmarkAvailable)
                    .invoke(new ParticipantSlotEntity.Commands.UnmarkAvailable(evt.slotId(), evt.participantId(), evt.participantType()));
            }
            case BookingEvent.ParticipantMarkedAvailable evt -> {
                logger.info("Participant {} marked available", evt.participantId());
                entityClient
                    .method(ParticipantSlotEntity::markAvailable)
                    .invoke(new ParticipantSlotEntity.Commands.MarkAvailable(evt.slotId(), evt.participantId(), evt.participantType()));
            }
            case BookingEvent.ParticipantCanceled evt -> {
                logger.info("Cancelling booking {} for participant {}", evt.bookingId(), evt.participantId());
                entityClient
                    .method(ParticipantSlotEntity::cancel)
                    .invoke(new ParticipantSlotEntity.Commands.Cancel(evt.slotId(), evt.participantId(), evt.participantType(), evt.bookingId()));
            }
        }

        return effects().done();
    }

    // Participant slots are keyed by a derived key made up of
    // {slotId}-{participantId}
    // We don't need the participant type here because the participant IDs
    // should always be unique/UUIDs
    private String participantSlotId(BookingEvent event) {
        return switch (event) {
            case BookingEvent.ParticipantBooked evt -> evt.slotId() + "-" + evt.participantId();
            case BookingEvent.ParticipantUnmarkedAvailable evt ->
                evt.slotId() + "-" + evt.participantId();
            case BookingEvent.ParticipantMarkedAvailable evt -> evt.slotId() + "-" + evt.participantId();
            case BookingEvent.ParticipantCanceled evt -> evt.slotId() + "-" + evt.participantId();
        };
    }
}
