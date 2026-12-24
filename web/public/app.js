// The page only talks to the public REST APIs of the three services. nginx passes /api/<service>/ on.

const MODES = {
    APPROVE: ['Approve', 'Every charge works.'],
    DECLINE: ['Decline', 'The provider says no. The stock is released and the order is cancelled.'],
    LOST_RESPONSE: ['Lose the answer', 'The charge works but its answer is lost. The retry must not charge twice.'],
    ERROR: ['Go offline', 'Charges fail and are retried. After 30 seconds the order gives up and is undone.'],
};

const STATE_NAMES = {
    RESERVING_STOCK: 'Reserving stock',
    CHARGING_PAYMENT: 'Charging the payment',
    CANCELLING_PAYMENT: 'Cancelling the payment',
    RELEASING_STOCK: 'Releasing the stock',
    COMPLETED: 'Order confirmed',
    CANCELLED: 'Order cancelled',
};

const UNDO_STATES = ['CANCELLING_PAYMENT', 'RELEASING_STOCK'];
const SAMPLE_PRODUCTS = [
    ['keyboard', 'Keyboard', 49.99, 20],
    ['headphones', 'Headphones', 129.00, 10],
    ['last-one', 'Signed poster (last one)', 15.50, 1],
];

let selectedOrderId = null;
const lastDrawn = {};

const byId = id => document.getElementById(id);
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

// ---------- helpers

async function api(service, path, {method = 'GET', body, headers = {}} = {}) {
    const response = await fetch(`/api/${service}${path}`, {
        method,
        headers: body ? {'Content-Type': 'application/json', ...headers} : headers,
        body: body && JSON.stringify(body),
    });
    const text = await response.text();
    if (!response.ok) {
        let message = `${service}-service is not answering (${response.status})`;
        try {
            const problem = JSON.parse(text);
            message = problem.errors?.map(e => `${e.field} ${e.message}`).join(', ') || problem.detail || message;
        } catch { /* not JSON, for example when the service is down */ }
        throw new Error(message);
    }
    return text ? JSON.parse(text) : null;
}

/** Builds an element. Text is always set as text, never as HTML, so data cannot inject markup. */
function element(tag, {text, ...properties} = {}, ...children) {
    const node = Object.assign(document.createElement(tag), properties);
    if (text !== undefined) node.textContent = text;
    node.append(...children);
    return node;
}

function showError(error) {
    const toast = byId('toast');
    toast.textContent = error.message;
    toast.hidden = false;
    clearTimeout(showError.timer);
    showError.timer = setTimeout(() => { toast.hidden = true; }, 6000);
}

/** Runs a click handler with its button disabled, and shows any error. */
function onClick(button, action) {
    button.addEventListener('click', async () => {
        button.disabled = true;
        try {
            await action();
        } catch (error) {
            showError(error);
        } finally {
            button.disabled = false;
        }
    });
}

/** Repeats a refresh for as long as the page is open. A failed round is simply tried again. */
async function repeat(refresh, pauseMs) {
    for (;;) {
        try {
            await refresh();
        } catch { /* the service status in the header shows what is wrong */ }
        await wait(pauseMs);
    }
}

/** Redraws only when the data is new, so a click or typed text is not lost to a refresh. */
function hasChanged(name, data) {
    const text = JSON.stringify(data);
    if (lastDrawn[name] === text) return false;
    lastDrawn[name] = text;
    return true;
}

/** Like crypto.randomUUID(), which browsers only offer on localhost and https. */
const newKey = () => Array.from(crypto.getRandomValues(new Uint8Array(16)),
    byte => byte.toString(16).padStart(2, '0')).join('');

const money = amount => amount == null ? '–' : amount.toFixed(2);
const shortId = id => id.slice(0, 8);

// ---------- payment provider

async function setProvider(mode, delayMs) {
    showProvider(await api('payment', '/mock-provider', {method: 'PUT', body: {mode, delayMs}}));
}

function showProvider({mode, delayMs}) {
    for (const button of byId('modes').children) {
        button.setAttribute('aria-pressed', button.value === mode);
    }
    byId('mode-help').textContent = MODES[mode][1];
    byId('delay').value = String(delayMs);
}

function currentMode() {
    return byId('modes').querySelector('[aria-pressed="true"]')?.value ?? 'APPROVE';
}

// ---------- products and orders

async function refreshProducts() {
    // The rush test makes its own products. They would only clutter the shop.
    const forSale = (await api('inventory', '/products')).filter(product => !product.id.startsWith('rush-'));
    if (!hasChanged('products', forSale)) return;
    if (forSale.length > 0) {
        byId('products').replaceChildren(...forSale.map(productRow));
        return;
    }
    const button = element('button', {text: 'Add sample products', className: 'primary'});
    onClick(button, async () => {
        for (const [id, name, price, initialStock] of SAMPLE_PRODUCTS) {
            await api('inventory', '/products', {method: 'POST', body: {id, name, price, initialStock}});
        }
        await refreshProducts();
    });
    byId('products').replaceChildren(button);
}

function productRow(product) {
    const quantity = element('input', {type: 'number', min: 1, max: 1000, value: 1, ariaLabel: `Quantity of ${product.name}`});
    const button = element('button', {text: 'Order', className: 'primary'});
    onClick(button, async () => select((await createOrder(product.id, Number(quantity.value))).id));
    return element('div', {className: 'product'},
        element('div', {}, element('b', {text: product.name}),
            element('span', {text: `${money(product.price)} · ${product.available} in stock`})),
        quantity, button);
}

function createOrder(productId, quantity, {key = newKey(), customerId = 'web-visitor'} = {}) {
    return api('order', '/orders', {
        method: 'POST',
        headers: {'Idempotency-Key': key, 'X-Correlation-Id': `web-${key.slice(0, 8)}`},
        body: {customerId, items: [{productId, quantity}]},
    });
}

async function refreshOrders() {
    const orders = (await api('order', '/orders?customerId=web-visitor')).slice(0, 10);
    if (!hasChanged('orders', [orders, selectedOrderId])) return;
    byId('orders').replaceChildren(...orders.map(order => {
        const link = element('button', {text: shortId(order.id), className: 'link'});
        link.addEventListener('click', () => select(order.id));
        return element('tr', {className: order.id === selectedOrderId ? 'selected' : ''},
            element('td', {}, link),
            element('td', {}, element('span', {text: order.status, className: `status ${order.status}`})),
            element('td', {text: money(order.totalAmount), className: 'num'}),
            element('td', {text: order.cancellationReason ?? ''}));
    }));
}

// ---------- the selected order

function select(orderId) {
    selectedOrderId = orderId;
    return Promise.all([refreshSelected(), refreshOrders()]);
}

async function refreshSelected() {
    if (!selectedOrderId) return;
    const id = selectedOrderId;
    const [order, saga] = await Promise.all([
        api('order', `/orders/${id}`),
        api('order', `/orders/${id}/saga`),
    ]);
    if (id !== selectedOrderId) return; // another order was picked in the meantime

    byId('order-title').textContent = `Order ${shortId(id)}`;
    const status = byId('order-status');
    status.textContent = order.status;
    status.className = `status ${order.status}`;
    status.hidden = false;
    byId('order-message').textContent = describe(order, saga);

    const visited = new Set(saga.steps.map(step => step.state));
    // If the order was undone or cancelled, the last forward step it reached is the one that failed.
    const wentWrong = [...UNDO_STATES, 'CANCELLED'].includes(saga.state);
    const failedState = wentWrong && (visited.has('CHARGING_PAYMENT') ? 'CHARGING_PAYMENT' : 'RESERVING_STOCK');
    for (const box of byId('map').children) {
        const state = box.dataset.state;
        const isCurrent = state === saga.state && order.status === 'PENDING';
        box.classList.toggle('current', isCurrent);
        box.classList.toggle('visited', visited.has(state) && !isCurrent);
        box.classList.toggle('failed', state === failedState);
        box.classList.toggle('undo', UNDO_STATES.includes(state));
    }

    const start = new Date(saga.steps[0].enteredAt);
    byId('steps').replaceChildren(...saga.steps.map(step => element('tr', {},
        element('td', {text: STATE_NAMES[step.state]}),
        element('td', {text: `${((new Date(step.enteredAt) - start) / 1000).toFixed(2)} s`, className: 'num'}))));
    byId('log-command').textContent = `docker compose --profile apps logs | grep ${saga.correlationId}`;
    byId('order-details').hidden = false;
}

function describe(order, saga) {
    if (order.status === 'CONFIRMED') return `Paid ${money(order.totalAmount)}. The stock is reserved.`;
    if (order.status === 'CANCELLED') {
        const undone = saga.steps.some(step => UNDO_STATES.includes(step.state));
        return `${order.cancellationReason}. ${undone ? 'Everything was undone.' : 'Nothing had to be undone.'}`;
    }
    if (saga.needsAttention) return `${STATE_NAMES[saga.state]} keeps failing. A person has to look at this.`;
    const secondsLeft = Math.max(0, Math.round((new Date(saga.deadlineAt) - Date.now()) / 1000));
    const next = UNDO_STATES.includes(saga.state) ? 'asks again' : 'gives up';
    return `${STATE_NAMES[saga.state]}. Without an answer, it ${next} in ${secondsLeft} s.`;
}

// ---------- failed messages

async function refreshDeadLetters() {
    const services = ['order', 'inventory', 'payment'];
    const lists = await Promise.all(services.map(service => api(service, '/dead-letters')));
    const waiting = lists.flatMap((letters, i) => letters
        .filter(letter => !letter.replayedAt)
        .map(letter => ({...letter, service: services[i]})));

    if (!hasChanged('dead-letters', waiting)) return;
    byId('dead-letters').hidden = waiting.length === 0;
    byId('dead-letter-rows').replaceChildren(...waiting.slice(0, 10).map(letter => {
        const button = element('button', {text: 'Replay'});
        onClick(button, async () => {
            await api(letter.service, `/dead-letters/${letter.id}/replay`, {method: 'POST'});
            await Promise.all([refreshDeadLetters(), select(letter.messageKey)]);
        });
        return element('tr', {},
            element('td', {text: `${messageType(letter)} for order ${shortId(letter.messageKey ?? 'unknown')}`}),
            element('td', {text: letter.error?.split('; ').pop() ?? ''}),
            element('td', {className: 'num'}, button));
    }));
}

function messageType(letter) {
    try {
        return JSON.parse(letter.body).type;
    } catch {
        return 'Unreadable message';
    }
}

// ---------- the two proofs

async function rush() {
    await setProvider('APPROVE', 0);
    const id = `rush-${Date.now()}`;
    await api('inventory', '/products', {
        method: 'POST', body: {id, name: 'Limited edition', price: 10, initialStock: 40},
    });
    byId('rush-result').hidden = false;
    showRush(0, 0);

    const sending = Promise.all(Array.from({length: 100}, () => createOrder(id, 1, {customerId: id})));
    sending.catch(() => {}); // reported by the await below
    let confirmed = 0;
    let cancelled = 0;
    while (confirmed + cancelled < 100) {
        const orders = await api('order', `/orders?customerId=${id}`);
        confirmed = orders.filter(order => order.status === 'CONFIRMED').length;
        cancelled = orders.filter(order => order.status === 'CANCELLED').length;
        showRush(confirmed, cancelled);
        await Promise.race([sending.then(() => wait(300)), wait(300)]); // stops here if sending failed
    }
    await sending;
    const {available} = await api('inventory', `/products/${id}/stock`);
    byId('rush-text').textContent = `${confirmed} confirmed, ${cancelled} cancelled, ${available} left in stock.`;
}

function showRush(confirmed, cancelled) {
    byId('rush-result').querySelector('.ok').style.width = `${confirmed}%`;
    byId('rush-result').querySelector('.bad').style.width = `${cancelled}%`;
    byId('rush-text').textContent = `${confirmed} confirmed, ${cancelled} cancelled, ${100 - confirmed - cancelled} to go`;
}

async function sendTwice() {
    const products = await api('inventory', '/products');
    const product = products.find(p => p.available > 0 && !p.id.startsWith('rush-'));
    if (!product) throw new Error('Add a product with some stock first');

    const key = newKey();
    const [first, second] = await Promise.all([
        createOrder(product.id, 1, {key}),
        createOrder(product.id, 1, {key}),
    ]);
    byId('twice-text').textContent = first.id === second.id
        ? `Two requests, one order: ${shortId(first.id)}.`
        : `Two different orders were created: ${shortId(first.id)} and ${shortId(second.id)}.`;
    await select(first.id);
}

// ---------- start

async function refreshHealth() {
    const items = await Promise.all(['order', 'inventory', 'payment'].map(async service => {
        const isUp = await api(service, '/actuator/health').then(() => true, () => false);
        return element('li', {text: `${service}-service${isUp ? '' : ' is down'}`, className: isUp ? 'up' : 'down'});
    }));
    byId('health').replaceChildren(...items);
}

for (const [mode, [label]] of Object.entries(MODES)) {
    const button = element('button', {text: label, value: mode});
    onClick(button, () => setProvider(mode, Number(byId('delay').value)));
    byId('modes').append(button);
}
byId('delay').addEventListener('change', event =>
    setProvider(currentMode(), Number(event.target.value)).catch(showError));

byId('new-product').addEventListener('submit', async event => {
    event.preventDefault();
    const form = event.target;
    try {
        await api('inventory', '/products', {
            method: 'POST',
            body: {
                id: `web-${newKey().slice(0, 8)}`,
                name: form.elements.name.value,
                price: Number(form.elements.price.value),
                initialStock: Number(form.elements.stock.value),
            },
        });
        form.reset();
        await refreshProducts();
    } catch (error) {
        showError(error);
    }
});

onClick(byId('rush'), rush);
onClick(byId('twice'), sendTwice);

repeat(async () => showProvider(await api('payment', '/mock-provider')), 3000);
repeat(refreshHealth, 3000);
repeat(refreshSelected, 300);
repeat(refreshProducts, 1000);
repeat(refreshOrders, 1000);
repeat(refreshDeadLetters, 1000);
