import React from 'react'
import ReactDOM from 'react-dom/client'
import NotificationSystem from '../events.tsx'
import './index.css'

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <NotificationSystem />
  </React.StrictMode>,
)

