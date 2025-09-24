package io.example.application;

import akka.javasdk.annotations.ComponentId;
import akka.javasdk.annotations.Consume;
import akka.javasdk.annotations.Query;
import akka.javasdk.view.TableUpdater;
import akka.javasdk.view.View;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ComponentId("view-participant-slots")
public class ParticipantSlotsView extends View {

    private static Logger logger = LoggerFactory.getLogger(ParticipantSlotsView.class);

    @Consume.FromEventSourcedEntity(ParticipantSlotEntity.class)
    public static class ParticipantSlotsViewUpdater extends TableUpdater<SlotRow> {
        public Effect<SlotRow> onEvent(ParticipantSlotEntity.Event event) {
            return switch(event) {
                case ParticipantSlotEntity.Event.MarkedAvailable evt ->
                        effects().updateRow(new SlotRow(evt.slotId(), evt.participantId(), evt.participantType().name(), "", "available"));
                case ParticipantSlotEntity.Event.UnmarkedAvailable evt ->
                        effects().updateRow(new SlotRow(evt.slotId(), evt.participantId(), evt.participantType().name(), "", "unavailable"));
                case ParticipantSlotEntity.Event.Booked evt ->
                        effects().updateRow(new SlotRow(evt.slotId(), evt.participantId(), evt.participantType().name(), evt.bookingId(), "booked"));
                case ParticipantSlotEntity.Event.Canceled evt ->
                        effects().updateRow(new SlotRow(evt.slotId(), evt.participantId(), evt.participantType().name(), evt.bookingId(), "canceled"));
            };
        }
    }

    public record SlotRow(
            String slotId,
            String participantId,
            String participantType,
            String bookingId,
            String status) {
    }

    public record ParticipantStatusInput(String participantId, String status) {
    }

    public record SlotList(List<SlotRow> slots) {
    }

    @Query("SELECT * as slots FROM view_participant_slots WHERE participantId = :participantId")
    public QueryEffect<SlotList> getSlotsByParticipant(String participantId) {
        logger.info("Get slots for participant {}", participantId);
        return queryResult();
    }

    @Query("SELECT * as slots FROM view_participant_slots WHERE participantId = :participantId AND status = :status")
    public QueryEffect<SlotList> getSlotsByParticipantAndStatus(ParticipantStatusInput input) {
        logger.info("Get slots for participant {} and status {}", input.participantId(), input.status());
        return queryResult();
    }
}
