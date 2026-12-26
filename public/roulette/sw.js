// Shows the raffle notice. The push has no body, so the text comes from the current schedule.
self.addEventListener('push', (event) => {
    event.waitUntil((async () => {
        let body = 'May balita sa raffle. Buksan ang page.';
        try {
            const s = await (await fetch('/roulette/api/state', { cache: 'no-store' })).json();
            const left = s.drawAt - s.now;
            if (!s.drawAt) body = 'Magsisimula na ang raffle! Buksan ang page at manatiling online.';
            else if (left <= 11 * 60000) body = `${Math.max(1, Math.ceil(left / 60000))} minuto na lang bago ang raffle. Buksan na ang page.`;
            else body = 'Ang raffle ay sa ' + new Date(s.drawAt).toLocaleString('fil-PH', { timeZone: 'Asia/Manila', month: 'long', day: 'numeric', hour: 'numeric', minute: '2-digit' }) + '.';
        } catch (e) {}
        await self.registration.showNotification('🎉 New Year Giveaway', { body, icon: '/roulette/icon.svg', tag: 'raffle', renotify: true, vibrate: [200, 100, 200] });
    })());
});
self.addEventListener('notificationclick', (event) => {
    event.notification.close();
    event.waitUntil(clients.matchAll({ type: 'window', includeUncontrolled: true }).then((all) => {
        const open = all.find((c) => new URL(c.url).pathname === '/roulette');
        return open ? open.focus() : clients.openWindow('/roulette');
    }));
});
