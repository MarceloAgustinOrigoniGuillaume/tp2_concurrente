use crate::testing::redirect::cluster_event_redirector::ClusterEventRedirector;
use crate::testing::redirect::event_redirector::EventRedirector;

pub trait RedirectorAll: EventRedirector + ClusterEventRedirector {}
