// don't change the prewritten code
// change the code for 'join' event

import express from 'express';
import http from 'http';
import { Server } from 'socket.io';
import cors from 'cors';
import { messageModel } from './message.schema.js';
import { text } from 'stream/consumers';

export const app = express();
app.use(cors());

export const server = http.createServer(app);

const io = new Server(server, {
    cors: {
        origin: '*',
        methods: ["GET", "POST"]
    }
});

io.on("connection", (socket) => {
    console.log("Connection made.");

    socket.on("join", async (data) => {
        // Emit a welcome message to the user who joined
        // write your code here
        try{
            const {username, room, timeRange} = data;

        let startTime = new Date(0); // default = from beginning
        if(timeRange){
            const now = new Date();
            if(timeRange === "24h"){
                startTime = new Date(now.getTime() - 24 * 60 * 60 * 1000);
            }else if(timeRange === "7d"){
                startTime = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);
            }
            // we can add more ranges here (e.g. 30d, 1h, etc.)
        }


       //2. fetch messages from the database within the specified time range
       const previousMessages = await messageModel.find({
        room, timestamp:{ $gte: startTime}
       }).sort({timestamp: 1 }); // chronological order the messages by timestamp
        
       //3. send history only to the newly joined user
       socket.emit("previousMessages", previousMessages);

       // 4. Emit a welcome message to all users in the same room
       socket.emit("message", {text: `Welcome, ${username}!`});

       // 5. Broadcast to others in the same room
       socket.broadcast.io(room).emit("message", {text: `${username} has joined the room.`});

       // 6. Finally join the room
       socket.join(room);
    }catch(error){
        console.error("Error in join event:", error);
    }
    });

    socket.on("sendMessage", async (data) => {

        const message = new messageModel({
            username: data.username,
            text: data.message,
            room: data.room
        })

        await message.save();

        // Broadcast the received message to all users in the same room
        io.to(data.room).emit("message", {
            username: data.username,
            text: data.message,
            timestamp: message.timestamp
        });
    });

    socket.on("disconnect", () => {
        console.log("Connection disconnected.");
    });
});


