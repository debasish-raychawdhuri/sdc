use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::mpsc::{Receiver, Sender};

pub struct Party {
    pub id: u16,
    sending_channel: Sender<Message>,
    receiving_channel: Receiver<Message>,
}

struct PartyNotFoundError {
    id: u16,
}

impl std::fmt::Display for PartyNotFoundError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Party not found with id: {}", self.id)
    }
}

pub struct MessagingContext<'a> {
    sender: &'a Party,
    recipients: &'a HashMap<u16, Party>,
}
impl<'a> MessagingContext<'a> {
    pub fn send_message(&self, recipient: u16, content: Vec<u8>) -> Result<(), PartyNotFoundError> {
        let message = Message {
            sender: recipient,
            recipient: self
                .recipients
                .get(&recipient)
                .ok_or(PartyNotFoundError { id: recipient })?
                .id,
            content,
        };
        self.sender.sending_channel.send(message).unwrap();
        Ok(())
    }
    pub fn broadcast_message(&self, content: Vec<u8>) -> Result<(), PartyNotFoundError> {
        for recipient in self.recipients.values() {
            self.send_message(recipient.id, content.clone());
        }
        Ok(())
    }
    pub fn get_sender_id(&self) -> u16 {
        self.sender.id
    }
    pub fn get_recipient_ids(&self) -> Vec<u16> {
        self.recipients.keys().cloned().collect()
    }
}
pub trait MessageHandler {
    fn handle_message(&self, context: MessagingContext, data: &[u8]);
}

#[derive(Clone)]
struct Message {
    sender: u16,
    recipient: u16,
    content: Vec<u8>,
}

struct Application {
    id: u16,
    parties: HashMap<u16, Party>,
    outbound_message_queue: Receiver<Message>,
    incoming_message_delivery_channels: HashMap<u16, Sender<Message>>,
    handlers: Vec<Box<dyn MessageHandler>>,
}

impl Application {
    fn run(&self) {
        // Main loop to process messages
        while let Ok(message) = self.outbound_message_queue.recv() {
            for handler in &self.handlers {
                let context = MessagingContext {
                    sender: self.parties.get(&message.sender).unwrap().clone(),
                    recipients: &self.parties,
                };
                handler.handle_message(context, &message.content);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_works() {}
}
