# Mobility Intelligence Platform - Frontend

A React and TypeScript dashboard for monitoring a real-time public transport mobility analytics platform.

## Technology Stack

- React 19
- TypeScript
- Vite
- Tailwind CSS 4
- TanStack Query
- Recharts
- Lucide React

## Features

- API service health monitoring
- ClickHouse readiness monitoring
- Average vehicle speed by route
- Hourly vehicle event volume
- Responsive dashboard layout
- Automatic data refresh through TanStack Query
- Loading, error and empty states
- Lazy-loaded dashboard analytics components

## Prerequisites

- Node.js 22+
- npm
- Mobility Intelligence backend

## Getting Started

From the frontend directory, install dependencies:

    npm install

Start the development server:

    npm run dev

Open http://localhost:5173 in your browser.

The Vite development server proxies API requests to http://localhost:8000.

## Configuration

By default, the frontend uses relative API URLs and the Vite proxy.

For a different API host, create a .env.local file:

    VITE_API_BASE_URL=http://localhost:8000

## Backend API Integration

| Endpoint | Purpose |
|---|---|
| GET /health | API health status |
| GET /ready | Backend readiness |
| GET /api/v1/analytics/routes/average-speed | Average speed by route |
| GET /api/v1/analytics/events/hourly | Hourly event volume |
| GET /api/v1/analytics/vehicles/{vehicle_id}/events | Vehicle event history |

The frontend communicates with the backend API only. It does not connect directly to Kafka, PostgreSQL or ClickHouse.

## Available Scripts

| Command | Description |
|---|---|
| npm run dev | Start development server |
| npm run build | Type-check and create production build |
| npm run lint | Run ESLint |
| npm run preview | Preview production build locally |

## Production Build

    npm run build
    npm run preview

The production build is generated in the dist/ directory.

## Project Structure

    frontend/
    ├── public/
    ├── src/
    │   ├── components/
    │   │   ├── dashboard/
    │   │   └── layout/
    │   ├── hooks/
    │   ├── lib/
    │   ├── types/
    │   ├── App.tsx
    │   ├── index.css
    │   └── main.tsx
    ├── index.html
    ├── package.json
    └── vite.config.ts

## Roadmap

- M13: Frontend dashboard foundation
- M14: Live map and vehicle explorer
- M15: Analytics and event monitoring
- M16: Mobility simulator controls
- M17: Deployment, documentation and demo
