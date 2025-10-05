import React, { useEffect, useState } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend } from 'recharts';

const Dashboard = () => {
  const [data, setData] = useState<any[]>([]);
  const [token, setToken] = useState('');

  useEffect(() => {
    const fetchData = async () => {
      const res = await fetch('http://localhost:8081/rsi');
      const json = await res.json();
      setData(json);
    };
    fetchData();
  }, []);

  return (
    <div className="p-6">
      <h1 className="text-2xl font-bold mb-4">Pump.fun Analytics Dashboard</h1>
      <LineChart width={800} height={400} data={data}>
        <CartesianGrid strokeDasharray="3 3" />
        <XAxis dataKey="token_address" />
        <YAxis />
        <Tooltip />
        <Legend />
        <Line type="monotone" dataKey="rsi" stroke="#82ca9d" />
      </LineChart>
    </div>
  );
};

export default Dashboard;
