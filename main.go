package main

import (
	"database/sql"
	"encoding/json"

	"log"
	"net/http"
	"time"

	"github.com/gorilla/mux"
	_ "github.com/lib/pq"
	"github.com/nats-io/stan.go"
	"github.com/rs/cors"
)

// Структуры данных
type Order struct {
	OrderUID          string    `json:"order_uid"`
	TrackNumber       string    `json:"track_number"`
	Entry             string    `json:"entry"`
	Delivery          Delivery  `json:"delivery"`
	Payment           Payment   `json:"payment"`
	Items             []Item    `json:"items"`
	Locale            string    `json:"locale"`
	InternalSignature string    `json:"internal_signature"`
	CustomerID        string    `json:"customer_id"`
	DeliveryService   string    `json:"delivery_service"`
	Shardkey          string    `json:"shardkey"`
	SmID              int       `json:"sm_id"`
	DateCreated       time.Time `json:"date_created"`
	OofShard          string    `json:"oof_shard"`
}

type Delivery struct {
	Name    string `json:"name"`
	Phone   string `json:"phone"`
	Zip     string `json:"zip"`
	City    string `json:"city"`
	Address string `json:"address"`
	Region  string `json:"region"`
	Email   string `json:"email"`
}

type Payment struct {
	Transaction  string `json:"transaction"`
	RequestID    string `json:"request_id"`
	Currency     string `json:"currency"`
	Provider     string `json:"provider"`
	Amount       int    `json:"amount"`
	PaymentDt    int64  `json:"payment_dt"`
	Bank         string `json:"bank"`
	DeliveryCost int    `json:"delivery_cost"`
	GoodsTotal   int    `json:"goods_total"`
	CustomFee    int    `json:"custom_fee"`
}

type Item struct {
	ChrtID      int    `json:"chrt_id"`
	TrackNumber string `json:"track_number"`
	Price       int    `json:"price"`
	Rid         string `json:"rid"`
	Name        string `json:"name"`
	Sale        int    `json:"sale"`
	Size        string `json:"size"`
	TotalPrice  int    `json:"total_price"`
	NmID        int    `json:"nm_id"`
	Brand       string `json:"brand"`
	Status      int    `json:"status"`
}

// Cache - простое in-memory хранилище
type Cache map[string]Order

func NewCache() Cache {
	return make(map[string]Order)
}

// Service - основной сервис
type Service struct {
	db    *sql.DB
	cache Cache
	sc    stan.Conn
}

func NewService(db *sql.DB, cache Cache) *Service {
	return &Service{
		db:    db,
		cache: cache,
	}
}

// Подключение к БД
func connectDB() (*sql.DB, error) {
	connStr := "host=localhost port=5432 user=postgres password=12345 dbname=wb_0 sslmode=disable"
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, err
	}

	if err = db.Ping(); err != nil {
		return nil, err
	}

	log.Println("Successfully connected to database")
	return db, nil
}

// Восстановление кэша из БД
func (s *Service) RestoreCacheFromDB() error {
	log.Println("Restoring cache from database...")

	rows, err := s.db.Query(`
		SELECT o.order_uid, o.track_number, o.entry, o.locale, o.internal_signature,
		       o.customer_id, o.delivery_service, o.shardkey, o.sm_id, o.date_created, o.oof_shard
		FROM orders o
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		var order Order
		err := rows.Scan(
			&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale,
			&order.InternalSignature, &order.CustomerID, &order.DeliveryService,
			&order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
		)
		if err != nil {
			log.Printf("Error scanning order: %v", err)
			continue
		}

		// Загружаем delivery
		err = s.db.QueryRow(`
			SELECT name, phone, zip, city, address, region, email
			FROM delivery WHERE order_uid = $1
		`, order.OrderUID).Scan(
			&order.Delivery.Name, &order.Delivery.Phone, &order.Delivery.Zip,
			&order.Delivery.City, &order.Delivery.Address, &order.Delivery.Region,
			&order.Delivery.Email,
		)
		if err != nil {
			log.Printf("Error loading delivery for order %s: %v", order.OrderUID, err)
		}

		// Загружаем payment
		err = s.db.QueryRow(`
			SELECT transaction, request_id, currency, provider, amount, payment_dt,
			       bank, delivery_cost, goods_total, custom_fee
			FROM payment WHERE order_uid = $1
		`, order.OrderUID).Scan(
			&order.Payment.Transaction, &order.Payment.RequestID, &order.Payment.Currency,
			&order.Payment.Provider, &order.Payment.Amount, &order.Payment.PaymentDt,
			&order.Payment.Bank, &order.Payment.DeliveryCost, &order.Payment.GoodsTotal,
			&order.Payment.CustomFee,
		)
		if err != nil {
			log.Printf("Error loading payment for order %s: %v", order.OrderUID, err)
		}

		// Загружаем items
		itemRows, err := s.db.Query(`
			SELECT chrt_id, track_number, price, rid, name, sale, size, total_price,
			       nm_id, brand, status
			FROM items WHERE order_uid = $1
		`, order.OrderUID)
		if err != nil {
			log.Printf("Error loading items for order %s: %v", order.OrderUID, err)
		} else {
			defer itemRows.Close()
			for itemRows.Next() {
				var item Item
				err := itemRows.Scan(
					&item.ChrtID, &item.TrackNumber, &item.Price, &item.Rid,
					&item.Name, &item.Sale, &item.Size, &item.TotalPrice,
					&item.NmID, &item.Brand, &item.Status,
				)
				if err != nil {
					log.Printf("Error scanning item: %v", err)
					continue
				}
				order.Items = append(order.Items, item)
			}
		}

		s.cache[order.OrderUID] = order
		count++
	}

	log.Printf("Cache restored: %d orders loaded", count)
	return nil
}

// Сохранение заказа в БД
func (s *Service) SaveOrder(order Order) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Вставка в orders
	_, err = tx.Exec(`
		INSERT INTO orders (order_uid, track_number, entry, locale, internal_signature,
		                    customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (order_uid) DO NOTHING
	`, order.OrderUID, order.TrackNumber, order.Entry, order.Locale, order.InternalSignature,
		order.CustomerID, order.DeliveryService, order.Shardkey, order.SmID, order.DateCreated, order.OofShard)
	if err != nil {
		return err
	}

	// Вставка в delivery
	_, err = tx.Exec(`
		INSERT INTO delivery (order_uid, name, phone, zip, city, address, region, email)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT DO NOTHING
	`, order.OrderUID, order.Delivery.Name, order.Delivery.Phone, order.Delivery.Zip,
		order.Delivery.City, order.Delivery.Address, order.Delivery.Region, order.Delivery.Email)
	if err != nil {
		return err
	}

	// Вставка в payment
	_, err = tx.Exec(`
		INSERT INTO payment (order_uid, transaction, request_id, currency, provider, amount,
		                     payment_dt, bank, delivery_cost, goods_total, custom_fee)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT DO NOTHING
	`, order.OrderUID, order.Payment.Transaction, order.Payment.RequestID, order.Payment.Currency,
		order.Payment.Provider, order.Payment.Amount, order.Payment.PaymentDt, order.Payment.Bank,
		order.Payment.DeliveryCost, order.Payment.GoodsTotal, order.Payment.CustomFee)
	if err != nil {
		return err
	}

	// Вставка items
	for _, item := range order.Items {
		_, err = tx.Exec(`
			INSERT INTO items (order_uid, chrt_id, track_number, price, rid, name, sale,
			                   size, total_price, nm_id, brand, status)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		`, order.OrderUID, item.ChrtID, item.TrackNumber, item.Price, item.Rid, item.Name,
			item.Sale, item.Size, item.TotalPrice, item.NmID, item.Brand, item.Status)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

// Обработка сообщения из NATS
func (s *Service) HandleMessage(msg *stan.Msg) {
	var order Order
	err := json.Unmarshal(msg.Data, &order)
	if err != nil {
		log.Printf("Error unmarshalling message: %v", err)
		return
	}

	log.Printf("Received order: %s", order.OrderUID)

	// Сохраняем в БД
	err = s.SaveOrder(order)
	if err != nil {
		log.Printf("Error saving order to DB: %v", err)
		return
	}

	// Сохраняем в кэш
	s.cache[order.OrderUID] = order
	log.Printf("Order %s saved successfully", order.OrderUID)
}

// HTTP обработчик для получения заказа
func (s *Service) GetOrderHandler(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	orderUID := vars["id"]

	order, exists := s.cache[orderUID]
	if !exists {
		http.Error(w, "Order not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}

func main() {
	// Подключение к БД
	db, err := connectDB()
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	// Инициализация кэша
	cache := NewCache()

	// Создание сервиса
	service := NewService(db, cache)

	// Восстановление кэша из БД
	err = service.RestoreCacheFromDB()
	if err != nil {
		log.Printf("Warning: failed to restore cache: %v", err)
	}

	// Подключение к NATS Streaming
	sc, err := stan.Connect("test-cluster", "order-service", stan.NatsURL("nats://localhost:4223"))
	if err != nil {
		log.Fatalf("Failed to connect to NATS Streaming: %v", err)
	}
	defer sc.Close()
	service.sc = sc

	log.Println("Connected to NATS Streaming")

	// Подписка на канал
	_, err = sc.Subscribe("orders", service.HandleMessage, stan.DurableName("order-service-durable"))
	if err != nil {
		log.Fatalf("Failed to subscribe: %v", err)
	}

	log.Println("Subscribed to 'orders' channel")

	// Запуск HTTP сервера
	router := mux.NewRouter()
	router.HandleFunc("/order/{id}", service.GetOrderHandler).Methods("GET")

	c := cors.New(cors.Options{
		AllowedOrigins: []string{"*"},
		AllowedMethods: []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders: []string{"*"},
	})

	handler := c.Handler(router)

	log.Println("Starting HTTP server on :8080")
	if err := http.ListenAndServe(":8080", handler); err != nil {
		log.Fatalf("Failed to start HTTP server: %v", err)
	}
}
