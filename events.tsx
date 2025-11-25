import React, { useState, useEffect, useRef } from 'react';
import { Bell, Send, CheckCircle, AlertCircle, Info, Mail, MessageSquare, DollarSign } from 'lucide-react';

// Simulated Kafka implementation
class KafkaSimulator {
  constructor() {
    this.topics = {};
    this.consumers = {};
    this.offset = 0;
  }

  createTopic(topicName) {
    if (!this.topics[topicName]) {
      this.topics[topicName] = [];
    }
  }

  produce(topicName, message) {
    if (!this.topics[topicName]) {
      this.createTopic(topicName);
    }
    
    const event = {
      ...message,
      offset: this.offset++,
      timestamp: Date.now(),
      topic: topicName
    };
    
    this.topics[topicName].push(event);
    this.notifyConsumers(topicName, event);
    return event;
  }

  subscribe(topicName, consumerId, callback) {
    if (!this.consumers[topicName]) {
      this.consumers[topicName] = {};
    }
    this.consumers[topicName][consumerId] = callback;
  }

  unsubscribe(topicName, consumerId) {
    if (this.consumers[topicName]) {
      delete this.consumers[topicName][consumerId];
    }
  }

  notifyConsumers(topicName, event) {
    if (this.consumers[topicName]) {
      Object.values(this.consumers[topicName]).forEach(callback => {
        setTimeout(() => callback(event), Math.random() * 500);
      });
    }
  }
}

const kafka = new KafkaSimulator();

const NotificationSystem = () => {
  const [events, setEvents] = useState([]);
  const [notifications, setNotifications] = useState([]);
  const [stats, setStats] = useState({
    total: 0,
    email: 0,
    sms: 0,
    push: 0
  });
  
  const eventLogRef = useRef(null);
  const notificationLogRef = useRef(null);

  useEffect(() => {
    // Initialize topics
    kafka.createTopic('user.events');
    kafka.createTopic('notifications');

    // Email Consumer
    kafka.subscribe('user.events', 'email-consumer', (event) => {
      if (event.data.notifyEmail) {
        const notification = {
          id: `email-${Date.now()}`,
          type: 'email',
          user: event.data.userId,
          message: `Email sent: ${event.data.message}`,
          timestamp: Date.now(),
          status: 'sent'
        };
        
        setNotifications(prev => [notification, ...prev]);
        setStats(prev => ({ ...prev, total: prev.total + 1, email: prev.email + 1 }));
        
        kafka.produce('notifications', {
          key: notification.id,
          data: notification
        });
      }
    });

    // SMS Consumer
    kafka.subscribe('user.events', 'sms-consumer', (event) => {
      if (event.data.notifySms) {
        const notification = {
          id: `sms-${Date.now()}`,
          type: 'sms',
          user: event.data.userId,
          message: `SMS sent: ${event.data.message}`,
          timestamp: Date.now(),
          status: 'sent'
        };
        
        setNotifications(prev => [notification, ...prev]);
        setStats(prev => ({ ...prev, total: prev.total + 1, sms: prev.sms + 1 }));
        
        kafka.produce('notifications', {
          key: notification.id,
          data: notification
        });
      }
    });

    // Push Notification Consumer
    kafka.subscribe('user.events', 'push-consumer', (event) => {
      if (event.data.notifyPush) {
        const notification = {
          id: `push-${Date.now()}`,
          type: 'push',
          user: event.data.userId,
          message: `Push notification: ${event.data.message}`,
          timestamp: Date.now(),
          status: 'sent'
        };
        
        setNotifications(prev => [notification, ...prev]);
        setStats(prev => ({ ...prev, total: prev.total + 1, push: prev.push + 1 }));
        
        kafka.produce('notifications', {
          key: notification.id,
          data: notification
        });
      }
    });

    return () => {
      kafka.unsubscribe('user.events', 'email-consumer');
      kafka.unsubscribe('user.events', 'sms-consumer');
      kafka.unsubscribe('user.events', 'push-consumer');
    };
  }, []);

  useEffect(() => {
    if (eventLogRef.current) {
      eventLogRef.current.scrollTop = 0;
    }
  }, [events]);

  useEffect(() => {
    if (notificationLogRef.current) {
      notificationLogRef.current.scrollTop = 0;
    }
  }, [notifications]);

  const produceEvent = (eventType, channels) => {
    const eventData = {
      key: `event-${Date.now()}`,
      data: {
        eventType,
        userId: `user-${Math.floor(Math.random() * 1000)}`,
        message: getMessageForEvent(eventType),
        notifyEmail: channels.includes('email'),
        notifySms: channels.includes('sms'),
        notifyPush: channels.includes('push')
      }
    };

    const event = kafka.produce('user.events', eventData);
    setEvents(prev => [event, ...prev]);
  };

  const getMessageForEvent = (eventType) => {
    const messages = {
      'order.placed': 'Your order has been placed successfully',
      'payment.received': 'Payment received - Thank you!',
      'account.login': 'New login detected to your account',
      'password.reset': 'Password reset requested'
    };
    return messages[eventType] || 'Event notification';
  };

  const EventButton = ({ type, label, icon: Icon, channels }) => (
    <button
      onClick={() => produceEvent(type, channels)}
      className="btn-primary"
    >
      <Icon size={18} />
      <span>{label}</span>
    </button>
  );

  const getNotificationIcon = (type) => {
    switch(type) {
      case 'email': return <Mail size={18} className="text-blue-400" />;
      case 'sms': return <MessageSquare size={18} className="text-green-400" />;
      case 'push': return <Bell size={18} className="text-purple-400" />;
      default: return <Info size={18} className="text-slate-400" />;
    }
  };

  return (
    <div className="min-h-screen bg-gradient-to-br from-slate-900 via-slate-800 to-slate-900 text-white p-6 relative overflow-hidden">
      {/* Animated background elements */}
      <div className="absolute inset-0 overflow-hidden pointer-events-none">
        <div className="absolute top-0 left-1/4 w-96 h-96 bg-blue-500/10 rounded-full blur-3xl animate-pulse-slow"></div>
        <div className="absolute bottom-0 right-1/4 w-96 h-96 bg-purple-500/10 rounded-full blur-3xl animate-pulse-slow" style={{ animationDelay: '1s' }}></div>
      </div>
      
      <div className="max-w-7xl mx-auto relative z-10">
        {/* Header */}
        <div className="mb-8 animate-slideIn">
          <h1 className="text-4xl font-bold mb-2 flex items-center gap-3 bg-gradient-to-r from-blue-400 to-purple-400 bg-clip-text text-transparent">
            <Bell className="text-blue-400 animate-pulse-slow" size={36} />
            Kafka Event-Driven Notification System
          </h1>
          <p className="text-slate-400 text-lg">Real-time event processing with multiple notification channels</p>
        </div>

        {/* Stats Dashboard */}
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4 mb-8">
          <div className="stat-card">
            <div className="text-slate-400 text-sm mb-2 font-medium">Total Notifications</div>
            <div className="text-4xl font-bold bg-gradient-to-r from-blue-400 to-cyan-400 bg-clip-text text-transparent">{stats.total}</div>
            <div className="mt-2 h-1 bg-gradient-to-r from-blue-500 to-cyan-500 rounded-full"></div>
          </div>
          <div className="stat-card">
            <div className="text-slate-400 text-sm mb-2 font-medium flex items-center gap-2">
              <Mail size={14} className="text-blue-400" /> Email
            </div>
            <div className="text-4xl font-bold text-blue-400">{stats.email}</div>
            <div className="mt-2 h-1 bg-blue-500 rounded-full"></div>
          </div>
          <div className="stat-card">
            <div className="text-slate-400 text-sm mb-2 font-medium flex items-center gap-2">
              <MessageSquare size={14} className="text-green-400" /> SMS
            </div>
            <div className="text-4xl font-bold text-green-400">{stats.sms}</div>
            <div className="mt-2 h-1 bg-green-500 rounded-full"></div>
          </div>
          <div className="stat-card">
            <div className="text-slate-400 text-sm mb-2 font-medium flex items-center gap-2">
              <Bell size={14} className="text-purple-400" /> Push
            </div>
            <div className="text-4xl font-bold text-purple-400">{stats.push}</div>
            <div className="mt-2 h-1 bg-purple-500 rounded-full"></div>
          </div>
        </div>

        {/* Event Producers */}
        <div className="glass-card-hover p-6 mb-6">
          <h2 className="text-xl font-semibold mb-4 flex items-center gap-2 text-slate-200">
            <Send size={20} className="text-blue-400" />
            Event Producers
          </h2>
          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            <EventButton 
              type="order.placed" 
              label="Place Order" 
              icon={CheckCircle}
              channels={['email', 'sms', 'push']}
            />
            <EventButton 
              type="payment.received" 
              label="Process Payment" 
              icon={DollarSign}
              channels={['email', 'push']}
            />
            <EventButton 
              type="account.login" 
              label="Login Event" 
              icon={AlertCircle}
              channels={['email', 'push']}
            />
            <EventButton 
              type="password.reset" 
              label="Password Reset" 
              icon={Info}
              channels={['email', 'sms']}
            />
          </div>
        </div>

        {/* Logs */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          {/* Event Log */}
          <div className="glass-card-hover p-6">
            <h2 className="text-xl font-semibold mb-4 text-slate-200 flex items-center gap-2">
              <div className="w-2 h-2 bg-green-400 rounded-full animate-pulse"></div>
              Event Stream (user.events)
            </h2>
            <div 
              ref={eventLogRef}
              className="space-y-2 max-h-96 overflow-y-auto scrollbar-thin"
            >
              {events.length === 0 ? (
                <div className="text-slate-500 text-center py-12">
                  <Send size={48} className="mx-auto mb-4 opacity-20" />
                  <p>No events yet. Click a button above to produce events.</p>
                </div>
              ) : (
                events.map((event, index) => (
                  <div 
                    key={event.offset}
                    className="event-card animate-slideIn"
                    style={{ animationDelay: `${index * 0.05}s` }}
                  >
                    <div className="flex justify-between items-start mb-2">
                      <span className="font-mono text-blue-400 font-semibold">{event.data.eventType}</span>
                      <span className="text-slate-500 text-xs font-mono bg-slate-800/50 px-2 py-1 rounded">offset: {event.offset}</span>
                    </div>
                    <div className="text-slate-300 mb-2 font-medium">{event.data.message}</div>
                    <div className="text-slate-500 text-xs mb-3">User: <span className="text-slate-400 font-mono">{event.data.userId}</span></div>
                    <div className="flex gap-2 mt-2 flex-wrap">
                      {event.data.notifyEmail && (
                        <span className="px-2 py-1 bg-blue-900/40 text-blue-300 rounded-md text-xs font-medium border border-blue-700/50">Email</span>
                      )}
                      {event.data.notifySms && (
                        <span className="px-2 py-1 bg-green-900/40 text-green-300 rounded-md text-xs font-medium border border-green-700/50">SMS</span>
                      )}
                      {event.data.notifyPush && (
                        <span className="px-2 py-1 bg-purple-900/40 text-purple-300 rounded-md text-xs font-medium border border-purple-700/50">Push</span>
                      )}
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>

          {/* Notification Log */}
          <div className="glass-card-hover p-6">
            <h2 className="text-xl font-semibold mb-4 text-slate-200 flex items-center gap-2">
              <div className="w-2 h-2 bg-blue-400 rounded-full animate-pulse"></div>
              Notifications Sent
            </h2>
            <div 
              ref={notificationLogRef}
              className="space-y-2 max-h-96 overflow-y-auto scrollbar-thin"
            >
              {notifications.length === 0 ? (
                <div className="text-slate-500 text-center py-12">
                  <Bell size={48} className="mx-auto mb-4 opacity-20" />
                  <p>No notifications sent yet.</p>
                </div>
              ) : (
                notifications.map((notification, index) => (
                  <div 
                    key={notification.id}
                    className="notification-card"
                    style={{ animationDelay: `${index * 0.05}s` }}
                  >
                    <div className="flex items-start gap-3">
                      <div className="mt-0.5">
                        {getNotificationIcon(notification.type)}
                      </div>
                      <div className="flex-1 min-w-0">
                        <div className="font-medium text-slate-200 mb-1">{notification.message}</div>
                        <div className="text-slate-500 text-xs flex items-center gap-2 flex-wrap">
                          <span>To: <span className="text-slate-400 font-mono">{notification.user}</span></span>
                          <span>•</span>
                          <span>{new Date(notification.timestamp).toLocaleTimeString()}</span>
                        </div>
                      </div>
                      <CheckCircle size={18} className="text-green-500 flex-shrink-0 animate-pulse-slow" />
                    </div>
                  </div>
                ))
              )}
            </div>
          </div>
        </div>

        {/* Architecture Info */}
        <div className="mt-6 glass-card-hover p-6">
          <h3 className="text-lg font-semibold mb-4 text-slate-200 flex items-center gap-2">
            <Info size={20} className="text-blue-400" />
            System Architecture
          </h3>
          <div className="text-slate-300 text-sm space-y-3">
            <div className="flex items-start gap-3 p-3 rounded-lg bg-slate-900/30 border border-slate-700/50">
              <div className="w-2 h-2 rounded-full bg-blue-400 mt-1.5 flex-shrink-0"></div>
              <p><strong className="text-blue-400">Topic:</strong> user.events - All user-related events are published here</p>
            </div>
            <div className="flex items-start gap-3 p-3 rounded-lg bg-slate-900/30 border border-slate-700/50">
              <div className="w-2 h-2 rounded-full bg-green-400 mt-1.5 flex-shrink-0"></div>
              <p><strong className="text-green-400">Consumers:</strong> Email, SMS, and Push notification services consume events independently</p>
            </div>
            <div className="flex items-start gap-3 p-3 rounded-lg bg-slate-900/30 border border-slate-700/50">
              <div className="w-2 h-2 rounded-full bg-purple-400 mt-1.5 flex-shrink-0"></div>
              <p><strong className="text-purple-400">Event-Driven:</strong> Each consumer processes events asynchronously based on channel preferences</p>
            </div>
            <div className="flex items-start gap-3 p-3 rounded-lg bg-slate-900/30 border border-slate-700/50">
              <div className="w-2 h-2 rounded-full bg-yellow-400 mt-1.5 flex-shrink-0"></div>
              <p><strong className="text-yellow-400">Scalability:</strong> Add more consumers without modifying producers. Each service scales independently.</p>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};

export default NotificationSystem;

