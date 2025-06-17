use crate::testing::actor_messages::EventValidator;

#[derive(Debug)]
pub struct MessageValidator {
    messages: Vec<EventValidator>,
}

impl MessageValidator {
    pub fn new() -> Self {
        Self {
            messages: Vec::new(),
        }
    }
    pub fn from(messages: Vec<EventValidator>) -> Self {
        Self { messages: messages }
    }

    pub fn from_iter<K>(iterator: K) -> Self
    where
        K: IntoIterator<Item = EventValidator>,
    {
        Self {
            messages: iterator.into_iter().collect::<Vec<_>>(),
        }
    }

    pub fn iter(&self) -> std::slice::Iter<'_, EventValidator> {
        self.messages.iter()
    }

    pub fn with_filter_by<K: Fn(&EventValidator) -> bool>(&self, filter: K) -> Self {
        Self::from_iter(
            self.messages
                .iter()
                .filter(|entry| {
                    return (filter)(entry);
                })
                .cloned(),
        )
    }

    pub fn with_filter_src(&self, src: &String) -> Self {
        Self::from_iter(
            self.messages
                .iter()
                .filter(|entry| {
                    return entry.has_source_str(&src);
                })
                .cloned(),
        )
    }

    pub fn with_filter_target(&self, target: &String) -> Self {
        Self::from_iter(
            self.messages
                .iter()
                .filter(|entry| {
                    return entry.has_target_str(target);
                })
                .cloned(),
        )
    }

    // 'a
    pub fn replace_with<K>(&mut self, iterator: K)
    where
        K: IntoIterator<Item = EventValidator>,
    {
        self.messages = iterator.into_iter().collect::<Vec<_>>();
    }

    pub fn push(&mut self, validator: EventValidator) {
        self.messages.push(validator);
    }

    pub fn len(&self) -> usize {
        self.messages.len()
    }

    pub fn get(&self, index: usize) -> EventValidator {
        self.messages[index].clone()
    }

    pub fn get_ref(&self, index: usize) -> &'_ EventValidator {
        &self.messages[index]
    }

    pub fn assert<K: Fn(&EventValidator)>(&self, index: usize, validator: K) {
        (validator)(&self.messages[index])
    }

    pub fn show(&self) {
        let mut ind: usize = 0;
        println!(
            "\n----------SHOW VALIDATOR MESSAGES {}",
            self.messages.len()
        );
        for message in &self.messages {
            println!("{} => from: {} to: {}", ind, message.src, message.target);
            println!("=> At '{:?}'", message.timestamp);
            println!(
                "=> Message type: {} Data: {}",
                message.event.event_type, message.event.data
            );
            println!("");
            ind += 1;
        }
        println!("----------SHOW VALIDATOR MESSAGES END\n");
    }
}
